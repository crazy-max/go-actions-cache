package actionscache

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/pkg/errors"
)

const maxBackoff = time.Second * 90
const minBackoff = time.Second * 1

var defaultBackoffPool = &BackoffPool{}

type BackoffPool struct {
	mu      sync.Mutex
	queue   []chan struct{}
	timer   *time.Timer
	backoff time.Duration
	target  time.Time
}

func (b *BackoffPool) Wait(ctx context.Context, timeout time.Duration) error {
	b.mu.Lock()
	if b.timer == nil {
		b.mu.Unlock()
		return nil
	}

	done := make(chan struct{})
	b.queue = append(b.queue, done)

	b.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	case <-time.After(timeout):
		return errors.Errorf("maximum timeout reached")
	}
}

func (b *BackoffPool) Reset() {
	b.mu.Lock()
	b.reset()
	b.backoff = 0
	b.mu.Unlock()
}
func (b *BackoffPool) reset() {
	for _, done := range b.queue {
		close(done)
	}
	b.queue = nil
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
}

func (b *BackoffPool) Delay() {
	b.mu.Lock()
	if b.timer != nil {
		minTime := time.Now().Add(minBackoff / 2)
		if b.target.Before(minTime) {
			b.target = minTime
			b.timer.Stop()
			b.setupTimer()
		}
		b.mu.Unlock()
		return
	}

	if b.backoff == 0 {
		b.backoff = minBackoff
	}

	b.target = time.Now().Add(jitter(b.backoff))
	b.setupTimer()

	b.mu.Unlock()
}

func (b *BackoffPool) setupTimer() {
	var t *time.Timer
	b.timer = time.AfterFunc(time.Until(b.target), func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.timer != t {
			return
		}
		b.reset()
		b.backoff = min(2*b.backoff, maxBackoff)
	})
	t = b.timer
}

// jitter returns a delay between half the backoff and the full backoff (exclusive).
func jitter(backoff time.Duration) time.Duration {
	return backoff/2 + rand.N(backoff/2)
}
