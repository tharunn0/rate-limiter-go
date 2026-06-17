// Package valve provides a flexible rate-limiting library with support for multiple storage backends.
package valve

import (
	"context"
)

type Limiter struct {
	// Backend can be redis or in memory
	Backend
}

// Option defines a functional option for configuring a Limiter.
type Option func(*Limiter)

func WithBackend(backend Backend) Option {
	return func(l *Limiter) {
		l.Backend = backend
	}
}

func NewLimiter(opts ...Option) (*Limiter, error) {
	limiter := &Limiter{}

	for _, opt := range opts {
		opt(limiter)
	}

	if limiter.Backend == nil {
		return nil, ErrBackendRequired
	}

	return limiter, nil
}

// Allow is a shorthand for AllowN(ctx, key, 1).
func (l *Limiter) Allow(ctx context.Context, key string) (Result, error) {
	return l.AllowN(ctx, key, 1)
}

// AllowN checks if a request with the given value of n is allowed for the specified key.
func (l *Limiter) AllowN(ctx context.Context, key string, n int64) (Result, error) {
	return l.Backend.AllowN(ctx, key, n)
}
