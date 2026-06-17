package valve

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Lua script placeholder for the sliding window counter algorithm.
const slidingWindowCounterScript = `
-- TODO: implement sliding window counter Lua script
return {1, 0, 0}
`

// redisSlidingWindowCounter implements the Backend interface using Redis
// with the sliding window counter algorithm.
type redisSlidingWindowCounter struct {
	client         *redis.Client
	maxTokens      uint32
	refillInterval time.Duration
	script         *redis.Script
}

// NewRedisSlidingWindowCounter creates a new redisSlidingWindowCounter.
func NewRedisSlidingWindowCounter(client *redis.Client, maxTokens uint32, refillInterval time.Duration) (Backend, error) {

	if client == nil {
		return nil, ErrBackendRequired
	}

	if maxTokens <= 0 {
		return nil, ErrInvalidMaxTokens
	}

	if refillInterval <= 0 {
		return nil, ErrInvalidRefillInterval
	}

	return &redisSlidingWindowCounter{
		client:         client,
		maxTokens:      maxTokens,
		refillInterval: refillInterval,
		script:         redis.NewScript(slidingWindowCounterScript),
	}, nil
}

// Allow checks if a request is allowed based on the sliding window counter rate limit.
func (r *redisSlidingWindowCounter) AllowN(ctx context.Context, key string, n int64) (Result, error) {
	return Result{}, nil
}
