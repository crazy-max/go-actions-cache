package actionscache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

func init() {
	Log = log.Printf
}

func TestCheckResponsePlainText(t *testing.T) {
	err := checkResponse(&http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Body:       io.NopCloser(bytes.NewBufferString("no healthy upstream")),
	})
	require.EqualError(t, err, "unexpected status 503: no healthy upstream")
	var he HTTPError
	require.ErrorAs(t, err, &he)
	require.Equal(t, http.StatusServiceUnavailable, he.StatusCode)
}

func TestCheckResponseTruncated(t *testing.T) {
	err := checkResponse(&http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Body:       io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF)),
	})
	require.EqualError(t, err, "unexpected status 503: unexpected EOF")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	var he HTTPError
	require.ErrorAs(t, err, &he)
	require.Equal(t, http.StatusServiceUnavailable, he.StatusCode)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestRetryResponses(t *testing.T) {
	for _, tc := range []struct {
		status   int
		attempts int
	}{
		{
			status:   http.StatusTooManyRequests,
			attempts: 2,
		},
		{
			status:   http.StatusBadGateway,
			attempts: 2,
		},
		{
			status:   http.StatusServiceUnavailable,
			attempts: 2,
		},
		{
			status:   http.StatusGatewayTimeout,
			attempts: 2,
		},
		{
			status:   http.StatusForbidden,
			attempts: 1,
		},
		{
			status:   http.StatusNotImplemented,
			attempts: 1,
		},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attempts := 0
				c := &Cache{opt: Opt{
					Timeout:     time.Minute,
					BackoffPool: &BackoffPool{},
					Client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
						attempts++
						body, err := io.ReadAll(req.Body)
						require.NoError(t, err)
						require.NoError(t, req.Body.Close())
						require.Equal(t, "payload", string(body))
						status := tc.status
						if attempts > 1 {
							status = http.StatusOK
						}
						return &http.Response{
							StatusCode: status,
							Body:       io.NopCloser(bytes.NewBufferString("upstream unavailable")),
						}, nil
					})},
				}}
				start := time.Now()
				resp, err := c.doWithRetries(context.Background(), &request{
					method: http.MethodPost,
					url:    "https://cache.example/test",
					body:   func() io.Reader { return bytes.NewBufferString("payload") },
				})
				if tc.attempts > 1 {
					require.NoError(t, err)
					require.NoError(t, resp.Body.Close())
					require.GreaterOrEqual(t, time.Since(start), minBackoff/2)
					require.Less(t, time.Since(start), minBackoff)
				} else {
					require.Error(t, err)
				}
				require.Equal(t, tc.attempts, attempts)
			})
		})
	}
}

func TestReserveAfterServerError(t *testing.T) {
	for _, code := range []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attempts := 0
				c := &Cache{URL: "https://cache.example", Token: &jwt.Token{}, opt: optsWithDefaults(Opt{
					BackoffPool: &BackoffPool{},
					Client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
						attempts++
						status, body := code, "no healthy upstream"
						if attempts > 1 {
							status, body = http.StatusConflict, `{"typeKey":"ArtifactCacheItemAlreadyExistsException","message":"already exists"}`
						}
						return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewBufferString(body))}, nil
					})},
				})}
				_, err := c.reserveV1(t.Context(), "key")
				require.EqualError(t, err, fmt.Sprintf("retry returned already exists: unexpected status %d: no healthy upstream", code))
				require.NotErrorIs(t, err, os.ErrExist)
				require.Equal(t, 2, attempts)
			})
		})
	}
}

func TestRetryWithSharedPool(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		header string
		shared bool
	}{
		{
			name:   "server error",
			status: http.StatusServiceUnavailable,
		},
		{
			name:   "rate limited with zero delay",
			status: http.StatusTooManyRequests,
			header: "0",
		},
		{
			name:   "rate limited with positive delay",
			status: http.StatusTooManyRequests,
			header: "1",
		},
		{
			name:   "rate limited without delay",
			status: http.StatusTooManyRequests,
			shared: true,
		},
		{
			name:   "rate limited with malformed delay",
			status: http.StatusTooManyRequests,
			header: "invalid",
			shared: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attempts := 0
				c := &Cache{opt: Opt{
					Timeout:     time.Minute,
					BackoffPool: &BackoffPool{},
					Client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						if r.URL.Path == "/retry" {
							attempts++
							if attempts == 1 {
								return &http.Response{StatusCode: tc.status, Header: http.Header{"Retry-After": {tc.header}}, Body: http.NoBody}, nil
							}
						}
						return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
					})},
				}}
				done := make(chan error, 1)
				start := time.Now()
				go func() {
					resp, err := c.doWithRetries(t.Context(), &request{method: http.MethodGet, url: "https://cache.example/retry"})
					if err == nil {
						resp.Body.Close()
					}
					done <- err
				}()
				synctest.Wait()
				time.Sleep(100 * time.Millisecond)
				resp, err := c.doWithRetries(t.Context(), &request{method: http.MethodGet, url: "https://cache.example/other"})
				require.NoError(t, err)
				resp.Body.Close()
				if tc.shared {
					require.GreaterOrEqual(t, time.Since(start), minBackoff/2)
				} else {
					require.Equal(t, 100*time.Millisecond, time.Since(start))
				}
				require.NoError(t, <-done)
				require.Equal(t, 2, attempts)
				if tc.header == "1" {
					require.Equal(t, time.Second, time.Since(start))
				} else {
					require.GreaterOrEqual(t, time.Since(start), minBackoff/2)
				}
			})
		})
	}
}

func TestLocalRetryHonorsRateLimitGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := &BackoffPool{}
		attempts := 0
		c := &Cache{opt: Opt{Timeout: time.Minute, BackoffPool: pool, Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			attempts++
			if attempts == 1 {
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{"Retry-After": {"1"}}, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})}}}
		done := make(chan error, 1)
		go func() {
			resp, err := c.doWithRetries(t.Context(), &request{method: http.MethodGet, url: "https://cache.example/test"})
			if err == nil {
				resp.Body.Close()
			}
			done <- err
		}()
		synctest.Wait()
		time.Sleep(900 * time.Millisecond)
		pool.Delay()
		gateOpens := pool.target
		require.NoError(t, <-done)
		require.Equal(t, gateOpens, time.Now())
		require.Equal(t, 2, attempts)
	})
}

func TestReserveConflict(t *testing.T) {
	for _, tc := range []struct {
		name           string
		first          int
		v2             bool
		conflictStatus int
		conflictBody   string
		wantExist      bool
	}{
		{
			name:           "v2 application conflict after outage",
			first:          http.StatusServiceUnavailable,
			v2:             true,
			conflictStatus: http.StatusOK,
			conflictBody:   `{"ok":false,"message":"cache entry already exists"}`,
		},
		{
			name:           "v2 application conflict without outage",
			v2:             true,
			conflictStatus: http.StatusOK,
			conflictBody:   `{"ok":false,"message":"cache entry already exists"}`,
		},
		{
			name:           "v1 conflict after rate limit",
			first:          http.StatusTooManyRequests,
			conflictStatus: http.StatusConflict,
			conflictBody:   `{"typeKey":"ArtifactCacheItemAlreadyExistsException","message":"already exists"}`,
			wantExist:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attempts := 0
				c := &Cache{IsV2: tc.v2, URL: "https://cache.example", Token: &jwt.Token{}, opt: optsWithDefaults(Opt{
					BackoffPool: &BackoffPool{},
					Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
						attempts++
						status, body := tc.conflictStatus, tc.conflictBody
						if tc.first != 0 && attempts == 1 {
							status, body = tc.first, "unavailable"
						}
						return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewBufferString(body))}, nil
					})},
				})}
				err := c.Save(t.Context(), "key", nil)
				var marker reservationConflictError
				require.False(t, errors.As(err, &marker))
				require.ErrorContains(t, err, "already exists")
				require.Equal(t, tc.wantExist, errors.Is(err, os.ErrExist))
				if tc.first == 0 {
					require.EqualError(t, err, "failed to reserve cache: cache entry already exists")
					require.Equal(t, 1, attempts)
					return
				}
				if !tc.wantExist {
					var he HTTPError
					require.ErrorAs(t, err, &he)
					require.Equal(t, tc.first, he.StatusCode)
				}
				require.Equal(t, 2, attempts)
			})
		})
	}
}

func TestReserveServerErrorWithConflictBody(t *testing.T) {
	attempts := 0
	c := &Cache{URL: "https://cache.example", Token: &jwt.Token{}, opt: optsWithDefaults(Opt{
		Timeout:     time.Second,
		BackoffPool: &BackoffPool{},
		Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			attempts++
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Retry-After": {"100"}},
				Body:       io.NopCloser(strings.NewReader(`{"typeKey":"ArtifactCacheItemAlreadyExistsException","message":"already exists"}`)),
			}, nil
		})},
	})}
	_, err := c.reserveV1(t.Context(), "key")
	var he HTTPError
	require.ErrorAs(t, err, &he)
	require.Equal(t, http.StatusServiceUnavailable, he.StatusCode)
	var conflict reservationConflictError
	require.False(t, errors.As(err, &conflict))
	require.NotErrorIs(t, err, os.ErrExist)
	require.Equal(t, 1, attempts)
}

func TestMutableRecoversAmbiguousReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var keys []string
		committed := false
		c := &Cache{URL: "https://cache.example", Token: &jwt.Token{}, opt: optsWithDefaults(Opt{
			BackoffPool: &BackoffPool{},
			Client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				status, body := http.StatusOK, ""
				switch {
				case r.Method == http.MethodGet:
					status = http.StatusNoContent
				case r.Method == http.MethodPost && r.URL.Path == "/_apis/artifactcache/caches":
					var reservation ReserveCacheReq
					require.NoError(t, json.NewDecoder(r.Body).Decode(&reservation))
					keys = append(keys, reservation.Key)
					switch len(keys) {
					case 1:
						status = http.StatusBadGateway
					case 2:
						status, body = http.StatusConflict, `{"typeKey":"ArtifactCacheItemAlreadyExistsException","message":"already exists"}`
					case 3:
						status, body = http.StatusConflict, `{"message":" Cache Entry Already Exists "}`
					default:
						body = `{"cacheId":2}`
					}
				case r.Method == http.MethodPatch:
				case r.Method == http.MethodPost && r.URL.Path == "/_apis/artifactcache/caches/2":
					committed = true
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewBufferString(body))}, nil
			})},
		})}
		err := c.SaveMutable(t.Context(), "key", 0, func(*Entry) (Blob, error) { return NewBlob([]byte("data")), nil })
		require.NoError(t, err)
		require.Equal(t, []string{"key#1", "key#1", "key#1", "key#2"}, keys)
		require.True(t, committed)
	})
}

func TestMutableRecoversV2ApplicationConflict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var keys []string
		c := &Cache{IsV2: true, URL: "https://cache.example", Token: &jwt.Token{}, opt: optsWithDefaults(Opt{
			BackoffPool: &BackoffPool{},
			Client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				status, body := http.StatusOK, `{"ok":false}`
				if strings.HasSuffix(r.URL.Path, "/CreateCacheEntry") {
					var reservation ReserveCacheReq
					require.NoError(t, json.NewDecoder(r.Body).Decode(&reservation))
					keys = append(keys, reservation.Key)
					switch len(keys) {
					case 1:
						status = http.StatusServiceUnavailable
					case 2, 3:
						body = `{"ok":false,"message":"cache entry already exists"}`
					default:
						body = `{"ok":false,"message":"a conflicting operation already exists"}`
						require.Len(t, keys, 4)
					}
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewBufferString(body))}, nil
			})},
		})}
		err := c.SaveMutable(t.Context(), "key", 0, func(*Entry) (Blob, error) { return NewBlob([]byte("data")), nil })
		require.EqualError(t, err, "failed to reserve cache: a conflicting operation already exists")
		require.Equal(t, []string{"key#1", "key#1", "key#1", "key#2"}, keys)
	})
}

func TestRetryDelayExtendsActiveTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := &BackoffPool{}
		pool.Delay()
		time.Sleep(time.Until(pool.target) - time.Millisecond)
		pool.Delay()
		start := time.Now()
		require.NoError(t, pool.Wait(t.Context(), time.Minute))
		require.Equal(t, minBackoff/2, time.Since(start))
	})
}

func TestRetryResponseTimeout(t *testing.T) {
	for _, retryAfter := range []string{"", "0", "2"} {
		t.Run("RetryAfter="+retryAfter, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pool := &BackoffPool{}
				defer pool.Reset()
				c := &Cache{opt: Opt{
					Timeout:     3 * time.Second,
					BackoffPool: pool,
					Client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
						time.Sleep(100 * time.Millisecond)
						return &http.Response{
							StatusCode: http.StatusServiceUnavailable,
							Header:     http.Header{"Retry-After": []string{retryAfter}},
							Body:       io.NopCloser(bytes.NewBufferString("no healthy upstream")),
						}, nil
					})},
				}}
				start := time.Now()
				_, err := c.doWithRetries(context.Background(), &request{
					method: http.MethodGet,
					url:    "https://cache.example/test",
				})
				require.ErrorContains(t, err, "maximum timeout")
				require.ErrorContains(t, err, "no healthy upstream")
				var he HTTPError
				require.ErrorAs(t, err, &he)
				require.Equal(t, http.StatusServiceUnavailable, he.StatusCode)
				require.LessOrEqual(t, time.Since(start), 3100*time.Millisecond)
			})
		})
	}
}

func TestRetryAttemptDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		callerLimit time.Duration
		stallBody   bool
	}{
		{
			name:        "headers",
			callerLimit: 8 * time.Second,
		},
		{
			name:        "error body",
			callerLimit: 8 * time.Second,
			stallBody:   true,
		},
		{
			name:        "caller deadline during headers",
			callerLimit: time.Second,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cause := errors.New("caller stopped")
				ctx, cancel := context.WithTimeoutCause(t.Context(), tc.callerLimit, cause)
				defer cancel()
				start := time.Now()
				attempts := 0
				c := &Cache{opt: Opt{
					Timeout:     2 * time.Second,
					BackoffPool: &BackoffPool{},
					Client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						attempts++
						if attempts == 1 {
							return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("unavailable"))}, nil
						}
						if !tc.stallBody {
							<-r.Context().Done()
							return nil, r.Context().Err()
						}
						return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(blockedReader{r.Context()})}, nil
					})},
				}}
				_, err := c.doWithRetries(ctx, &request{method: http.MethodGet, url: "https://cache.example/test"})
				require.Equal(t, 2, attempts)
				require.Equal(t, min(tc.callerLimit, c.opt.Timeout), time.Since(start))
				if tc.callerLimit < c.opt.Timeout {
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.ErrorIs(t, err, cause)
					require.ErrorContains(t, err, "unavailable")
					return
				}
				require.NoError(t, ctx.Err())
				require.ErrorContains(t, err, "maximum timeout reached")
				var he HTTPError
				require.ErrorAs(t, err, &he)
				require.Equal(t, http.StatusServiceUnavailable, he.StatusCode)
			})
		})
	}
}

func TestFirstRetryableBodyDeadline(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				start := time.Now()
				attempts := 0
				c := &Cache{opt: Opt{
					Timeout:     2 * time.Second,
					BackoffPool: &BackoffPool{},
					Client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						attempts++
						time.Sleep(time.Second)
						return &http.Response{StatusCode: status, Body: io.NopCloser(blockedReader{r.Context()})}, nil
					})},
				}}
				_, err := c.doWithRetries(ctx, &request{method: http.MethodGet, url: "https://cache.example/test"})
				require.Equal(t, c.opt.Timeout, time.Since(start))
				require.Equal(t, 1, attempts)
				require.NoError(t, ctx.Err())
				require.NotErrorIs(t, err, context.Canceled)
				require.ErrorContains(t, err, "maximum timeout reached")
				var he HTTPError
				require.ErrorAs(t, err, &he)
				require.Equal(t, status, he.StatusCode)
			})
		})
	}
}

func TestRetryBudgetStartsNoTimerOnFirstAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &Cache{opt: Opt{
			Timeout:     time.Second,
			BackoffPool: &BackoffPool{},
			Client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				time.Sleep(2 * time.Second)
				require.NoError(t, r.Context().Err())
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			})},
		}}
		resp, err := c.doWithRetries(t.Context(), &request{method: http.MethodGet, url: "https://cache.example/test"})
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	})
}

type blockedReader struct{ ctx context.Context }

func (r blockedReader) Read([]byte) (int, error) {
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

func TestRetrySuccessBodyOutlivesDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attemptCtx context.Context
		c := &Cache{opt: Opt{
			Timeout:     2 * time.Second,
			BackoffPool: &BackoffPool{},
			Client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if attemptCtx == nil {
					attemptCtx = r.Context()
					return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
				}
				attemptCtx = r.Context()
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("cache entry"))}, nil
			})},
		}}
		resp, err := c.doWithRetries(t.Context(), &request{method: http.MethodGet, url: "https://cache.example/test"})
		require.NoError(t, err)
		time.Sleep(c.opt.Timeout)
		require.NoError(t, attemptCtx.Err())
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, "cache entry", string(data))
		require.NoError(t, resp.Body.Close())
		require.ErrorIs(t, attemptCtx.Err(), context.Canceled)
	})
}

func TestRetryDelayExhaustsBudget(t *testing.T) {
	for _, tc := range []struct {
		name       string
		timeout    time.Duration
		retryAfter string
	}{
		{
			name:    "backoff exceeds budget",
			timeout: 100 * time.Millisecond,
		},
		{
			name:       "retry after equals budget",
			timeout:    time.Second,
			retryAfter: "1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attempts := 0
				c := &Cache{opt: Opt{
					Timeout:     tc.timeout,
					BackoffPool: &BackoffPool{},
					Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
						attempts++
						return &http.Response{
							StatusCode: http.StatusServiceUnavailable,
							Header:     http.Header{"Retry-After": {tc.retryAfter}},
							Body:       http.NoBody,
						}, nil
					})},
				}}
				start := time.Now()
				_, err := c.doWithRetries(t.Context(), &request{method: http.MethodGet, url: "https://cache.example/test"})
				var he HTTPError
				require.ErrorAs(t, err, &he)
				require.Equal(t, http.StatusServiceUnavailable, he.StatusCode)
				require.Equal(t, 1, attempts)
				require.Zero(t, time.Since(start))
			})
		})
	}
}

func TestRetryAfterMinimum(t *testing.T) {
	for _, header := range []string{"0", "5", "date"} {
		t.Run(header, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				value := header
				if value == "date" {
					value = start.Add(5 * time.Second).UTC().Format(http.TimeFormat)
				}
				attempts := 0
				failedBody := &retryTestBody{Reader: io.MultiReader(bytes.NewBufferString("unavailable"), iotest.ErrReader(io.ErrUnexpectedEOF))}
				c := &Cache{opt: Opt{
					Timeout:     time.Minute,
					BackoffPool: &BackoffPool{},
					Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
						attempts++
						if attempts == 1 {
							return &http.Response{
								StatusCode: http.StatusServiceUnavailable,
								Header:     http.Header{"Retry-After": {value}},
								Body:       failedBody,
							}, nil
						}
						require.True(t, failedBody.closed)
						return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
					})},
				}}
				resp, err := c.doWithRetries(t.Context(), &request{
					method: http.MethodGet,
					url:    "https://cache.example/test",
				})
				require.NoError(t, err)
				resp.Body.Close()
				require.Equal(t, 2, attempts)
				if header == "0" {
					require.GreaterOrEqual(t, time.Since(start), minBackoff/2)
					require.Less(t, time.Since(start), minBackoff)
				} else {
					require.Equal(t, 5*time.Second, time.Since(start))
				}
			})
		})
	}
}

func TestRetryCancellation(t *testing.T) {
	for _, header := range []string{"", "30", "malformed"} {
		t.Run("RetryAfter="+header, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				pool := &BackoffPool{}
				defer pool.Reset()
				body := &retryTestBody{Reader: bytes.NewBufferString("unavailable")}
				attempts := 0
				c := &Cache{opt: Opt{
					Timeout:     time.Minute,
					BackoffPool: pool,
					Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
						attempts++
						return &http.Response{
							StatusCode: http.StatusTooManyRequests,
							Header:     http.Header{"Retry-After": {header}},
							Body:       body,
						}, nil
					})},
				}}
				done := make(chan error, 1)
				go func() {
					_, err := c.doWithRetries(ctx, &request{
						method: http.MethodGet,
						url:    "https://cache.example/test",
					})
					done <- err
				}()
				synctest.Wait()
				require.True(t, body.closed)
				start := time.Now()
				cancel()
				err := <-done
				require.ErrorIs(t, err, context.Canceled)
				require.ErrorContains(t, err, "unexpected status 429: unavailable")
				require.Equal(t, 1, attempts)
				require.Zero(t, time.Since(start))
			})
		})
	}
}

func TestRetryCancellationCause(t *testing.T) {
	cause := errors.New("caller stopped")
	canceled, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	expired, stop := context.WithDeadlineCause(t.Context(), time.Now().Add(-time.Second), cause)
	defer stop()

	for _, ctx := range []context.Context{canceled, expired} {
		t.Run(ctx.Err().Error(), func(t *testing.T) {
			for _, lastErr := range []error{nil, errors.New("HTTP 503")} {
				err := retryWaitError(ctx, ctx.Err(), lastErr)
				require.ErrorIs(t, err, ctx.Err())
				require.ErrorIs(t, err, cause)
				require.Equal(t, cause, errors.Cause(err))
				if lastErr != nil {
					require.EqualError(t, err, "last cache response: HTTP 503: caller stopped")
				} else {
					require.EqualError(t, err, "caller stopped")
				}
			}
		})
	}
}

type retryTestBody struct {
	io.Reader
	closed bool
}

func (b *retryTestBody) Close() error {
	b.closed = true
	return nil
}

func TestTokenScopes(t *testing.T) {
	// this token is expired
	noValidateToken = true
	defer func() {
		noValidateToken = false
	}()
	c, err := New("eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiIsIng1dCI6InNiM29QbEhYRi0tV3lEZFBwM0FXRzEtWFhJdyJ9.eyJuYW1laWQiOiJkZGRkZGRkZC1kZGRkLWRkZGQtZGRkZC1kZGRkZGRkZGRkZGQiLCJzY3AiOiJBY3Rpb25zLkdlbmVyaWNSZWFkOjAwMDAwMDAwLTAwMDAtMDAwMC0wMDAwLTAwMDAwMDAwMDAwMCBBY3Rpb25zLlVwbG9hZEFydGlmYWN0czowMDAwMDAwMC0wMDAwLTAwMDAtMDAwMC0wMDAwMDAwMDAwMDAvMTpCdWlsZC9CdWlsZC83NiBMb2NhdGlvblNlcnZpY2UuQ29ubmVjdCBSZWFkQW5kVXBkYXRlQnVpbGRCeVVyaTowMDAwMDAwMC0wMDAwLTAwMDAtMDAwMC0wMDAwMDAwMDAwMDAvMTpCdWlsZC9CdWlsZC83NiIsIklkZW50aXR5VHlwZUNsYWltIjoiU3lzdGVtOlNlcnZpY2VJZGVudGl0eSIsImh0dHA6Ly9zY2hlbWFzLnhtbHNvYXAub3JnL3dzLzIwMDUvMDUvaWRlbnRpdHkvY2xhaW1zL3NpZCI6IkRERERERERELUREREQtRERERC1ERERELURERERERERERERERCIsImh0dHA6Ly9zY2hlbWFzLm1pY3Jvc29mdC5jb20vd3MvMjAwOC8wNi9pZGVudGl0eS9jbGFpbXMvcHJpbWFyeXNpZCI6ImRkZGRkZGRkLWRkZGQtZGRkZC1kZGRkLWRkZGRkZGRkZGRkZCIsImF1aSI6IjVkYzhiNDZmLWQzODctNDYxOS04MTM0LTgyNTAzM2I0NWM1MSIsInNpZCI6ImVjMTY4YTc5LWVmZTctNDc0OC05NjZjLTgwYTdkMjJmNTQ0NyIsImFjIjoiW3tcIlNjb3BlXCI6XCJyZWZzL2hlYWRzL3Rlc3RcIixcIlBlcm1pc3Npb25cIjozfSx7XCJTY29wZVwiOlwicmVmcy9oZWFkcy9tYXN0ZXJcIixcIlBlcm1pc3Npb25cIjoxfV0iLCJvcmNoaWQiOiIyNzEyOTAzZi01NzJjLTQxMjEtYmQwMC1kZDJhOTI0MDczMDIuaGVsbG9fd29ybGRfam9iLl9fZGVmYXVsdCIsImlzcyI6InZzdG9rZW4uYWN0aW9ucy5naXRodWJ1c2VyY29udGVudC5jb20iLCJhdWQiOiJ2c3Rva2VuLmFjdGlvbnMuZ2l0aHVidXNlcmNvbnRlbnQuY29tfHZzbzpmMTE5YzYyNS0yYzU1LTQ1MTgtYThmZC1jZGIyMzliYTNjMGYiLCJuYmYiOjE2MDY4MTI2MjksImV4cCI6MTYwNjgzNTQyOX0.lYlDkfZ6VHimS8Y5NdEmLdIqYwekB3pGBhtg6hLEb3s-Vdm6hLOP-8Ukmi0PWipSaFA33LqC5T-i1OSdM1eRCpcwZ0CES9ii4HcBrsE5JfoyGLHiYiUa5HvRJNDUd9Cbt0w_oghDV7fZ-kMOx7r4mfvaeUQDVS_fs9tCi6LFyG6h6ItYdddTsBfV9yPwjbyBSZIGTXiuaEhEYfJl24P9TRMjPUWYDeA0t_ERohowOlVCnHqJfOfrBtwEipsUN3OujLozYdoiPddhmzmer0D-HLo9VwGQllmyiaEF7MdVi7hjA44phULph62IWiTPbr-1ktOhLMTP1V-8CvF1nse59w", "", false, Opt{})
	require.NoError(t, err)
	require.True(t, len(c.Scopes()) > 0)

	wasWrite := false
	for _, s := range c.Scopes() {
		if s.Permission&PermissionWrite != 0 {
			wasWrite = true
		}
		require.True(t, s.Scope != "")
	}
	require.True(t, wasWrite)
}

func TestSaveLoad(t *testing.T) {
	key := newID()
	ctx := context.TODO()

	c, err := TryEnv(Opt{})
	require.NoError(t, err)
	if c == nil {
		t.SkipNow()
	}

	ce, err := c.Load(ctx, key)
	require.NoError(t, err)
	require.Nil(t, ce)

	err = c.Save(ctx, key, NewBlob([]byte("foobar")))
	require.NoError(t, err)

	// v2 API is not immediately consistent
	time.Sleep(2 * time.Second)

	ce, err = c.Load(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, ce)

	require.NotEqual(t, ce.Key, "")
	buf := bytes.NewBuffer(nil)
	err = ce.WriteTo(ctx, buf)
	require.NoError(t, err)
	require.Equal(t, "foobar", buf.String())

	ce, err = c.Load(ctx, key[:5])
	require.NoError(t, err)
	require.NotNil(t, ce)

	require.NotEqual(t, ce.Key, "")
	buf = bytes.NewBuffer(nil)
	err = ce.WriteTo(ctx, buf)
	require.NoError(t, err)
	require.Equal(t, "foobar", buf.String())
}

func TestExistingKey(t *testing.T) {
	key := "go-actions-cache-key1"
	ctx := context.TODO()

	c, err := TryEnv(Opt{})
	require.NoError(t, err)
	if c == nil {
		t.SkipNow()
	}

	// may fail because already exists from previous run
	c.Save(ctx, key, NewBlob([]byte("foo1")))

	err = c.Save(ctx, key, NewBlob([]byte("foo2")))
	require.Error(t, err)
	var gae GithubAPIError
	require.True(t, errors.As(err, &gae), "error was %+v", err)
	require.Equal(t, "ArtifactCacheItemAlreadyExistsException", gae.TypeKey)
	require.True(t, errors.Is(err, os.ErrExist))
	var he HTTPError
	require.True(t, errors.As(err, &he), "error was %+v", err)
	require.Equal(t, http.StatusConflict, he.StatusCode)
}

func TestChunkedSave(t *testing.T) {
	ctx := context.TODO()

	c, err := TryEnv(Opt{})
	require.NoError(t, err)
	if c == nil {
		t.SkipNow()
	}
	oldChunkSize := UploadChunkSize
	UploadChunkSize = 2

	id := newID()
	err = c.Save(ctx, id, NewBlob([]byte("0123456789")))
	require.NoError(t, err)

	UploadChunkSize = oldChunkSize

	// v2 API is not immediately consistent
	time.Sleep(2 * time.Second)

	ce, err := c.Load(ctx, id)
	require.NoError(t, err)
	require.NotNil(t, ce)

	buf := &bytes.Buffer{}
	err = ce.WriteTo(ctx, buf)
	require.NoError(t, err)

	require.Equal(t, "0123456789", buf.String())

	rac := ce.Download(ctx)
	dt := make([]byte, 3)
	n, err := rac.ReadAt(dt, 2)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, "234", string(dt[:n]))

	n, err = rac.ReadAt(dt, 2+3)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, "567", string(dt[:n]))

	n, err = rac.ReadAt(dt, 3)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, "345", string(dt[:n]))

	n, err = rac.ReadAt(dt, 8)
	require.Error(t, err)
	require.True(t, errors.Is(err, io.EOF))
	require.Equal(t, 2, n)
	require.Equal(t, "89", string(dt[:n]))
}

func TestEncryptedToken(t *testing.T) {
	enc := "U2FsdGVkX18yqVj9dENeyEax1M10IW5sBfxE50BNPe/IrqnC6ZCNxwxaVnE52D4M"
	url, token, err := decryptToken(enc, "bar")
	require.NoError(t, err)
	require.Equal(t, "iamurl", url)
	require.Equal(t, "iamtoken", token)
}

func TestPartialKeyOrder(t *testing.T) {
	ctx := context.TODO()

	c, err := TryEnv(Opt{})
	require.NoError(t, err)
	if c == nil {
		t.SkipNow()
	}

	rand := newID()

	key1 := "partial-" + rand + "foo22"
	dt := []byte("foo2")
	err = c.Save(ctx, key1, NewBlob(dt))
	require.NoError(t, err)

	key2 := "partial-" + rand + "fo"
	dt = []byte("fo")
	err = c.Save(ctx, key2, NewBlob(dt))
	require.NoError(t, err)

	key3 := "partial-" + rand + "foo1"
	dt = []byte("foo2")
	err = c.Save(ctx, key3, NewBlob(dt))
	require.NoError(t, err)

	// v2 API is not immediately consistent
	time.Sleep(2 * time.Second)

	ce, err := c.Load(ctx, "partial-"+rand+"foo")
	require.NoError(t, err)
	require.Equal(t, "partial-"+rand+"foo1", ce.Key)

	ce, err = c.Load(ctx, "partial-"+rand)
	require.NoError(t, err)
	require.Equal(t, "partial-"+rand+"foo1", ce.Key)

	ce, err = c.Load(ctx, "partial-"+rand+"foo3")
	require.NoError(t, err)
	require.Nil(t, ce)

	ce, err = c.Load(ctx, "partial-"+rand+"foo2")
	require.NoError(t, err)
	require.Equal(t, "partial-"+rand+"foo22", ce.Key)
}

func TestMutable(t *testing.T) {
	ctx := context.TODO()

	c, err := TryEnv(Opt{})
	require.NoError(t, err)
	if c == nil {
		t.SkipNow()
	}

	key := "mutable-" + newID()

	err = c.SaveMutable(ctx, key, 10*time.Second, func(ce *Entry) (Blob, error) {
		require.Nil(t, ce)
		return NewBlob([]byte("abc")), nil
	})
	require.NoError(t, err)

	// v2 API is not immediately consistent
	time.Sleep(2 * time.Second)

	err = c.SaveMutable(ctx, key, 10*time.Second, func(ce *Entry) (Blob, error) {
		require.NotNil(t, ce)
		expIdx := 1
		require.Equal(t, fmt.Sprintf("%s#%d", key, expIdx), ce.Key)
		buf := &bytes.Buffer{}
		err := ce.WriteTo(ctx, buf)
		require.NoError(t, err)
		return NewBlob(append(buf.Bytes(), []byte("def")...)), nil
	})
	require.NoError(t, err)

	// v2 API is not immediately consistent
	time.Sleep(2 * time.Second)

	ce, err := c.Load(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, ce)

	buf := &bytes.Buffer{}
	err = ce.WriteTo(ctx, buf)
	require.NoError(t, err)

	require.Equal(t, "abcdef", buf.String())
}

func TestMutableRace(t *testing.T) {
	ctx := context.TODO()

	c, err := TryEnv(Opt{})
	require.NoError(t, err)
	if c == nil {
		t.SkipNow()
	}

	key := "mutable-race-" + newID()

	err = c.SaveMutable(ctx, key, 10*time.Second, func(ce *Entry) (Blob, error) {
		require.Nil(t, ce)
		return NewBlob([]byte("123")), nil
	})
	require.NoError(t, err)

	addAnother := func() {
		err = c.SaveMutable(ctx, key, 10*time.Second, func(ce *Entry) (Blob, error) {
			require.NotNil(t, ce)
			buf := &bytes.Buffer{}
			err := ce.WriteTo(ctx, buf)
			require.NoError(t, err)
			return NewBlob(append(buf.Bytes(), []byte("456")...)), nil
		})
		require.NoError(t, err)
	}

	// v2 API is not immediately consistent
	time.Sleep(2 * time.Second)

	count := 0
	err = c.SaveMutable(ctx, key, 10*time.Second, func(ce *Entry) (Blob, error) {
		require.NotNil(t, ce)
		buf := &bytes.Buffer{}
		err := ce.WriteTo(ctx, buf)
		require.NoError(t, err)
		expIdx := 1
		if count == 0 {
			require.Equal(t, fmt.Sprintf("%s#%d", key, expIdx), ce.Key)
			addAnother()
		} else {
			require.NotEqual(t, fmt.Sprintf("%s#%d", key, expIdx), ce.Key)
		}
		count++
		return NewBlob(append(buf.Bytes(), []byte("789")...)), nil
	})
	require.NoError(t, err)

	// v2 API is not immediately consistent
	time.Sleep(2 * time.Second)

	ce, err := c.Load(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, ce)

	buf := &bytes.Buffer{}
	err = ce.WriteTo(ctx, buf)
	require.NoError(t, err)

	require.Equal(t, "123456789", buf.String())
}

func TestMutableCrash(t *testing.T) {
	ctx := context.TODO()

	c, err := TryEnv(Opt{})
	require.NoError(t, err)
	if c == nil {
		t.SkipNow()
	}

	key := "mutable-race-" + newID()

	// reserve key but don't do anything, as if crashed
	idx := 1
	_, _, err = c.reserve(ctx, fmt.Sprintf("%s#%d", key, idx))
	require.NoError(t, err)

	count := 0
	err = c.SaveMutable(ctx, key, 3*time.Second, func(ce *Entry) (Blob, error) {
		require.Nil(t, ce)
		count++
		return NewBlob([]byte("123")), nil
	})
	require.NoError(t, err)

	require.True(t, count > 1)

	// v2 API is not immediately consistent
	time.Sleep(2 * time.Second)

	ce, err := c.Load(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, ce)

	expIdx := 2
	require.Equal(t, fmt.Sprintf("%s#%d", key, expIdx), ce.Key)
}

func TestMutableUploadError(t *testing.T) {
	var committed bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /_apis/artifactcache/cache":
			w.WriteHeader(http.StatusNoContent)
		case "POST /_apis/artifactcache/caches":
			_, err := w.Write([]byte(`{"cacheId":1}`))
			require.NoError(t, err)
		case "PATCH /_apis/artifactcache/caches/1":
			w.WriteHeader(http.StatusBadRequest)
			_, err := w.Write([]byte(`{"message":"upload rejected"}`))
			require.NoError(t, err)
		case "POST /_apis/artifactcache/caches/1":
			committed = true
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	c := &Cache{
		URL:   server.URL,
		Token: &jwt.Token{},
		opt:   optsWithDefaults(Opt{Client: server.Client(), BackoffPool: &BackoffPool{}}),
	}
	err := c.SaveMutable(t.Context(), "key", 0, func(*Entry) (Blob, error) {
		return NewBlob([]byte("data")), nil
	})
	require.ErrorContains(t, err, "upload rejected")
	require.False(t, committed)
}

func TestRetryAfterDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		check := func(header string, want time.Duration, valid bool) {
			t.Helper()
			got, ok := retryAfterDelay(header)
			require.Equal(t, valid, ok, header)
			require.Equal(t, want, got, header)
		}
		check("5", 5*time.Second, true)
		check(time.Now().Add(5*time.Second).UTC().Format(http.TimeFormat), 5*time.Second, true)
		check("0", 0, true)
		for _, header := range []string{"-1", "  ", "nope", "184467440737095516160junk"} {
			check(header, 0, false)
		}
		for _, header := range []string{"9223372037", "18446744073709551616"} {
			check(header, time.Duration(math.MaxInt64), true)
		}
	})
}

func TestV2TwirpError(t *testing.T) {
	for _, test := range []struct {
		name     string
		status   int
		response string
		want     string
		exist    bool
	}{
		{
			name:     "with msg",
			status:   http.StatusConflict,
			response: `{"code":"already_exists","msg":"cache entry for key already exists"}`,
			want:     "cache entry for key already exists",
			exist:    true,
		},
		{
			name:     "cache entry for key without type",
			status:   http.StatusConflict,
			response: `{"message":"cache entry for key already exists"}`,
			want:     "cache entry for key already exists",
			exist:    true,
		},
		{
			name:     "unrelated conflict",
			status:   http.StatusConflict,
			response: `{"code":"aborted","msg":"cache entry already exists"}`,
			want:     "cache entry already exists",
		},
		{
			name:     "unrelated message without type",
			status:   http.StatusConflict,
			response: `{"message":"a conflicting operation already exists"}`,
			want:     "a conflicting operation already exists",
		},
		{
			name:     "cache entry message without conflict status",
			status:   http.StatusBadRequest,
			response: `{"message":"cache entry already exists"}`,
			want:     "cache entry already exists",
		},
		{
			name:     "without msg",
			status:   http.StatusBadRequest,
			response: `{"code":"invalid_argument"}`,
			want:     "invalid_argument",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				require.Equal(t, "/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry", request.URL.Path)
				writer.WriteHeader(test.status)
				_, err := writer.Write([]byte(test.response))
				require.NoError(t, err)
			}))
			defer server.Close()

			cache := &Cache{
				URL:   server.URL,
				Token: &jwt.Token{},
				opt:   optsWithDefaults(Opt{Client: server.Client(), BackoffPool: &BackoffPool{}}),
			}
			_, err := cache.reserveV2(t.Context(), "key")
			require.EqualError(t, err, test.want)
			require.Equal(t, test.exist, errors.Is(err, os.ErrExist))
			var he HTTPError
			require.ErrorAs(t, err, &he)
			require.Equal(t, test.status, he.StatusCode)
		})
	}
}

func TestV2WriteErrorMessage(t *testing.T) {
	for _, test := range []struct {
		name     string
		method   string
		response string
		want     string
		write    func(*Cache) error
	}{
		{
			name:     "reserve with message",
			method:   "CreateCacheEntry",
			response: `{"ok":false,"message":"You have reached your configured budget, your cache is now read only to prevent additional charges."}`,
			want:     "failed to reserve cache: You have reached your configured budget, your cache is now read only to prevent additional charges.",
			write: func(cache *Cache) error {
				_, err := cache.reserveV2(t.Context(), "key")
				return err
			},
		},
		{
			name:     "reserve without message",
			method:   "CreateCacheEntry",
			response: `{"ok":false}`,
			want:     "failed to reserve cache",
			write: func(cache *Cache) error {
				_, err := cache.reserveV2(t.Context(), "key")
				return err
			},
		},
		{
			name:     "commit with message",
			method:   "FinalizeCacheEntryUpload",
			response: `{"ok":false,"message":"cache is read only"}`,
			want:     "failed to commit cache: cache is read only",
			write: func(cache *Cache) error {
				return cache.commitV2(t.Context(), "key", 1)
			},
		},
		{
			name:     "commit without message",
			method:   "FinalizeCacheEntryUpload",
			response: `{"ok":false}`,
			want:     "failed to commit cache",
			write: func(cache *Cache) error {
				return cache.commitV2(t.Context(), "key", 1)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				require.Equal(t, "/twirp/github.actions.results.api.v1.CacheService/"+test.method, request.URL.Path)
				_, err := writer.Write([]byte(test.response))
				require.NoError(t, err)
			}))
			defer server.Close()

			cache := &Cache{
				URL:   server.URL,
				Token: &jwt.Token{},
				opt:   optsWithDefaults(Opt{Client: server.Client()}),
			}
			require.EqualError(t, test.write(cache), test.want)
		})
	}
}
