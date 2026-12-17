package ratelimiter

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestTokenBucketConcurrency(t *testing.T) {
	bucket := NewTokenBucket(10, 2)

	var allowed int32
	var wg sync.WaitGroup

	// Send 100 simultaneous requests.
	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			if bucket.Allow() {
				atomic.AddInt32(&allowed, 1)
			}
		}()
	}

	wg.Wait()

	// Only 10 requests should be allowed initially.
	if allowed != 10 {
		t.Errorf("Expected 10 allowed requests, got %d", allowed)
	}
}
