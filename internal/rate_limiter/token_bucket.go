package ratelimiter

import (
	"sync"
	"time"
)

type TokenBucket struct {
	mu         sync.Mutex
	capacity   float64
	tokens     float64
	refillRate float64
	lastRefill time.Time
}

func NewTokenBucket(capacity int, refillRate float64) *TokenBucket {
	now := time.Now()

	return &TokenBucket{
		capacity:   float64(capacity),
		tokens:     float64(capacity),
		refillRate: refillRate,
		lastRefill: now,
	}
}

func (b *TokenBucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()

	// Calculate elapsed time.
	elapsed := now.Sub(b.lastRefill).Seconds()

	// Refill tokens.
	b.tokens += elapsed * b.refillRate

	// Never exceed bucket capacity.
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}

	b.lastRefill = now

	// Reject request if no tokens are available.
	if b.tokens < 1 {
		return false
	}

	// Consume one token.
	b.tokens--

	return true
}
