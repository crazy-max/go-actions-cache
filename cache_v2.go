package actionscache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/pkg/errors"
)

func (c *Cache) reserveV2(ctx context.Context, key string) (string, error) {
	dt, err := json.Marshal(ReserveCacheReq{Key: key, Version: version(key)})
	if err != nil {
		return "", errors.WithStack(err)
	}
	req := c.newRequestV2(c.urlV2("CreateCacheEntry"), func() io.Reader {
		return bytes.NewReader(dt)
	})
	Log("save cache req %s body=%s", req.url, dt)
	resp, err := c.doWithRetries(ctx, req)
	if err != nil {
		return "", errors.WithStack(err)
	}
	defer resp.Body.Close()

	dt, err = io.ReadAll(io.LimitReader(resp.Body, 32*1024))
	if err != nil {
		return "", errors.WithStack(err)
	}
	Log("save cache resp %s body=%s", req.url, dt)
	var cr struct {
		OK              bool   `json:"ok"`
		SignedUploadURL string `json:"signed_upload_url"`
		Message         string `json:"message"`
	}
	if err := json.Unmarshal(dt, &cr); err != nil {
		return "", errors.WithStack(err)
	}

	if !cr.OK {
		if cr.Message != "" {
			return "", errors.Errorf("failed to reserve cache: %s", cr.Message)
		}
		return "", errors.New("failed to reserve cache")
	}
	return cr.SignedUploadURL, nil
}

var azureOptions = &blockblob.ClientOptions{
	ClientOptions: azcore.ClientOptions{
		Retry: policy.RetryOptions{
			MaxRetries:    10,
			MaxRetryDelay: 2 * time.Minute,
			RetryDelay:    10 * time.Second,
		},
	},
}

func (c *Cache) uploadV2(ctx context.Context, url string, b Blob) error {
	client, err := blockblob.NewClientWithNoCredential(url, azureOptions)
	if err != nil {
		return errors.WithStack(err)
	}

	// uploading with sized blocks requires io.File ¯\_(ツ)_/¯
	resp, err := client.UploadStream(ctx, &rc{ReaderAt: b}, nil)
	if err != nil {
		return errors.WithStack(err)
	}
	Log("upload cache %s %s", url, *resp.RequestID)
	return nil
}

func (ce *Entry) downloadV2(ctx context.Context) ReaderAtCloser {
	downloadURL := ce.URL
	var opened bool
	var etag *azcore.ETag
	return toReaderAtCloser(func(offset int64) (io.ReadCloser, error) {
		opts := &blob.DownloadStreamOptions{Range: blob.HTTPRange{Offset: offset}}
		if opened {
			if etag == nil {
				return nil, errors.New("cannot reopen cache blob without an ETag")
			}
			opts.AccessConditions = &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfMatch: etag}}
		}
		var retried bool
		for {
			client, err := blockblob.NewClientWithNoCredential(downloadURL, azureOptions)
			if err != nil {
				return nil, errors.WithStack(err)
			}
			resp, err := client.DownloadStream(ctx, opts)
			if err == nil {
				if !opened {
					opened = true
					etag = resp.ETag
				}
				return resp.Body, nil
			}

			var respErr *azcore.ResponseError
			if retried || ce.reload == nil || !errors.As(err, &respErr) {
				return nil, errors.WithStack(err)
			}
			// The signed URL may have expired or may point to a blob that no longer exists.
			missingBlob := respErr.StatusCode == http.StatusNotFound && respErr.ErrorCode == string(bloberror.BlobNotFound)
			if respErr.StatusCode != http.StatusForbidden && respErr.StatusCode != http.StatusUnauthorized && !missingBlob {
				return nil, errors.WithStack(err)
			}
			Log("reload download URL because error %v", err)
			freshURL, reloadErr := ce.reload(ctx)
			if reloadErr != nil {
				return nil, fmt.Errorf("%w: reload download URL: %w", err, reloadErr)
			}
			// An ETag identifies a revision within one blob resource.
			if opened && !sameBlobResource(downloadURL, freshURL) {
				return nil, errors.Wrap(err, "refreshed URL points to a different cache blob")
			}
			downloadURL = freshURL
			retried = true
		}
	})
}

func sameBlobResource(a, b string) bool {
	resource := func(raw string) (string, error) {
		u, err := url.Parse(raw)
		if err != nil {
			return "", err
		}
		query, err := url.ParseQuery(u.RawQuery)
		if err != nil {
			return "", err
		}
		selectors := url.Values{}
		for k, values := range query {
			switch k = strings.ToLower(k); k {
			case "snapshot", "versionid":
				if selectors.Has(k) || len(values) != 1 {
					return "", errors.New("ambiguous blob version")
				}
				selectors[k] = values
			}
		}
		u.RawQuery = selectors.Encode()
		u.ForceQuery = false
		u.Fragment = ""
		return u.String(), nil
	}
	left, err := resource(a)
	if err != nil {
		return false
	}
	right, err := resource(b)
	return err == nil && left == right
}

func (c *Cache) commitV2(ctx context.Context, key string, size int64) error {
	var payload = struct {
		Key       string `json:"key"`
		SizeBytes int64  `json:"size_bytes"`
		Version   string `json:"version"`
	}{
		Key:       key,
		SizeBytes: size,
		Version:   version(key),
	}

	dt, err := json.Marshal(payload)
	if err != nil {
		return errors.WithStack(err)
	}

	req := c.newRequestV2(c.urlV2("FinalizeCacheEntryUpload"), func() io.Reader {
		return bytes.NewReader(dt)
	})

	Log("commit cache req %s body=%s", req.url, dt)

	resp, err := c.doWithRetries(ctx, req)
	if err != nil {
		return errors.WithStack(err)
	}
	defer resp.Body.Close()

	dt, err = io.ReadAll(io.LimitReader(resp.Body, 32*1024))
	if err != nil {
		return errors.WithStack(err)
	}

	var cr struct {
		OK      bool   `json:"ok"`
		EntryID string `json:"entry_id"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(dt, &cr); err != nil {
		return errors.WithStack(err)
	}
	if !cr.OK {
		if cr.Message != "" {
			return errors.Errorf("failed to commit cache: %s", cr.Message)
		}
		return errors.New("failed to commit cache")
	}

	Log("commit cache resp %s %s", req.url, cr.EntryID)
	return nil
}

func (c *Cache) loadV2(ctx context.Context, keys ...string) (*Entry, error) {
	lookupVersion := version(keys[0])
	ce, err := c.lookupV2(ctx, lookupVersion, keys...)
	if err != nil || ce == nil {
		return ce, err
	}
	matchedKey := ce.Key
	ce.reload = func(ctx context.Context) (string, error) {
		v, err := c.lookupV2(ctx, lookupVersion, matchedKey)
		if err != nil {
			return "", err
		}
		if v == nil || v.Key != matchedKey {
			return "", errors.New("cache entry no longer exists")
		}
		return v.URL, nil
	}
	return ce, nil
}

func (c *Cache) lookupV2(ctx context.Context, lookupVersion string, keys ...string) (*Entry, error) {
	var payload = struct {
		Key         string   `json:"key"`
		RestoreKeys []string `json:"restore_keys"`
		Version     string   `json:"version"`
	}{
		Key:         keys[0],
		RestoreKeys: keys,
		Version:     lookupVersion,
	}
	dt, err := json.Marshal(payload)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	req := c.newRequestV2(c.urlV2("GetCacheEntryDownloadURL"), func() io.Reader {
		return bytes.NewReader(dt)
	})

	resp, err := c.doWithRetries(ctx, req)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer resp.Body.Close()

	dt, err = io.ReadAll(io.LimitReader(resp.Body, 32*1024))
	if err != nil {
		return nil, errors.WithStack(err)
	}

	var val struct {
		OK                bool   `json:"ok"`
		SignedDownloadURL string `json:"signed_download_url"`
		MatchedKey        string `json:"matched_key"`
	}

	if err := json.Unmarshal(dt, &val); err != nil {
		return nil, errors.WithStack(err)
	}

	if !val.OK {
		return nil, nil
	}

	var ce Entry
	ce.Key = val.MatchedKey
	ce.URL = val.SignedDownloadURL
	ce.IsAzureBlob = true
	ce.client = c.opt.Client

	return &ce, nil
}

func (c *Cache) newRequestV2(url string, body func() io.Reader) *request {
	return &request{
		method: "POST",
		url:    url,
		body:   body,
		headers: map[string]string{
			"Authorization": "Bearer " + c.Token.Raw,
			"Content-Type":  "application/json",
			"User-Agent":    c.opt.UserAgent,
		},
	}
}

func (c *Cache) urlV2(p string) string {
	return strings.TrimRight(c.URL, "/") + "/twirp/github.actions.results.api.v1.CacheService/" + p
}
