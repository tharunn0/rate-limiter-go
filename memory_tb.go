package valve

import (
	"context"
	"time"

	"github.com/tharunn0/valve/clock"
	"github.com/tharunn0/valve/shard"
)

const (
	defaultRate           = 1
	defaultMaxToken       = 1000
	defaultRefillInterval = time.Second
	defaultStalePeriod    = 1 * time.Hour
)

// bucket holds the state for a single rate-limited key.
type bucket struct {
	tokens     int64
	lastRefill time.Time
}

// memoryTokenBucket is an in-memory implementation of the Backend interface.
type memoryTokenBucket struct {
	rate           int64
	maxToken       int64
	refillInterval time.Duration

	tokenInterval time.Duration

	buckets     *shard.Map[*bucket]
	stalePeriod time.Duration

	clock clock.Clock

	closeCh chan struct{}
}

type mtbOption func(*memoryTokenBucket)

func WithRate(rate int64) mtbOption {
	return func(m *memoryTokenBucket) {
		m.rate = rate
	}
}

func WithMaxTokens(maxTokens int64) mtbOption {
	return func(m *memoryTokenBucket) {
		m.maxToken = maxTokens
	}
}

func WithRefillInterval(refillInterval time.Duration) mtbOption {
	return func(m *memoryTokenBucket) {
		m.refillInterval = refillInterval
	}
}

func WithStalePeriod(stalePeriod time.Duration) mtbOption {
	return func(m *memoryTokenBucket) {
		m.stalePeriod = stalePeriod
	}
}

func WithClock(c clock.Clock) mtbOption {
	return func(m *memoryTokenBucket) {
		m.clock = c
	}
}

// NewMemoryTokenBucket creates a new instance of memoryTokenBucket and starts a janitor goroutine.
func NewMemoryTokenBucket(options ...mtbOption) (Backend, error) {

	m := &memoryTokenBucket{
		rate:           defaultRate,
		maxToken:       defaultMaxToken,
		refillInterval: defaultRefillInterval,
		buckets:        shard.NewMap[*bucket](),
		stalePeriod:    defaultStalePeriod,
		clock:          clock.NewReal(),
	}

	for _, option := range options {
		option(m)
	}

	if m.rate <= 0 {
		return nil, ErrInvalidRate
	}

	if m.maxToken <= 0 {
		return nil, ErrInvalidMaxTokens
	}

	if m.refillInterval <= 0 {
		return nil, ErrInvalidRefillInterval
	}

	if m.stalePeriod <= 0 {
		return nil, ErrInvalidStalePeriod
	}

	m.tokenInterval = m.refillInterval / time.Duration(m.rate)

	// Start the background goroutine to clean up unused buckets
	go m.janitor()

	return m, nil
}

// Allow checks if a request is permitted for the given key using a token bucket algorithm.
func (m *memoryTokenBucket) AllowN(ctx context.Context, key string, n int64) (Result, error) {
	now := m.clock.Now()

	// Get the shard and lock it to ensure thread-safety for map access and bucket updates.
	s := m.buckets.GetShard(key)
	s.Lock()
	defer s.Unlock()

	// Retrieve the bucket for the given key; create and store a new one if it doesn't exist.
	b, ok := s.Entries[key]
	if !ok {
		b = &bucket{
			tokens:     m.maxToken,
			lastRefill: now,
		}
		s.Entries[key] = b
	}

	// Calculate tokens to add based on the time elapsed since the last refill.
	elapsed := now.Sub(b.lastRefill)
	tokensToAdd := int64(elapsed / m.tokenInterval)

	if tokensToAdd > 0 {
		b.tokens += tokensToAdd

		// Cap the tokens at maxToken.
		if b.tokens > m.maxToken {
			b.tokens = m.maxToken
		}

		// Update the lastRefill time by adding the exact duration of added tokens.
		// This prevents "drift" and ensures precise refill timing.
		b.lastRefill = b.lastRefill.Add(time.Duration(tokensToAdd) * m.tokenInterval)
	}

	var res Result

	// Check if the bucket has enough tokens for the requested cost.
	if b.tokens >= n {
		b.tokens -= n

		res.Allow = true
		res.Remaining = b.tokens
		res.RetryAfter = 0
		return res, nil
	}

	needed := n - b.tokens
	retryAfter := time.Duration(needed) * m.tokenInterval

	res.Allow = false
	res.Remaining = b.tokens
	res.RetryAfter = retryAfter

	return res, nil
}

// janitor runs in a background goroutine to periodically clean up stale buckets.
func (m *memoryTokenBucket) janitor() {
	// The janitor runs every (half the stalePeriod)
	ticker := time.NewTicker(m.stalePeriod / 2)

	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.evictStale()
		case <-m.closeCh:
			return
		}
	}
}

// evictStale removes all buckets that have not been used in the last stalePeriod.
func (m *memoryTokenBucket) evictStale() {
	now := m.clock.Now()
	numShards := m.buckets.NumShards()
	for i := 0; i < numShards; i++ {
		s := m.buckets.GetShardByIndex(i)
		s.Lock()
		for key, b := range s.Entries {
			if now.Sub(b.lastRefill) >= m.stalePeriod {
				delete(s.Entries, key)
			}
		}
		s.Unlock()
	}
}

func (m *memoryTokenBucket) Close() {
	close(m.closeCh)
}
