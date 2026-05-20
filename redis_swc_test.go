package valve

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestRedisSWC spins up a fresh miniredis instance and returns
// the redisSlidingWindowCounter alongside the miniredis server.
func newTestRedisSWC(t *testing.T, maxTokens uint32, refillInterval time.Duration) (*redisSlidingWindowCounter, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)

	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})

	backendI, err := NewRedisSlidingWindowCounter(client, maxTokens, refillInterval)
	if err != nil {
		t.Fatalf("unexpected error creating RedisSlidingWindowCounter: %v", err)
	}

	backend := backendI.(*redisSlidingWindowCounter)
	return backend, mr
}

// --- Constructor Validation ---

func TestNewRedisSWC_Constructor(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})

	tests := []struct {
		name           string
		client         *redis.Client
		maxTokens      uint32
		refillInterval time.Duration
		wantErr        error
	}{
		{
			name:           "valid parameters",
			client:         client,
			maxTokens:      10,
			refillInterval: time.Second,
			wantErr:        nil,
		},
		{
			name:           "nil client",
			client:         nil,
			maxTokens:      10,
			refillInterval: time.Second,
			wantErr:        ErrBackendRequired,
		},
		{
			name:           "zero max tokens",
			client:         client,
			maxTokens:      0,
			refillInterval: time.Second,
			wantErr:        ErrInvalidMaxTokens,
		},
		{
			name:           "zero refill interval",
			client:         client,
			maxTokens:      10,
			refillInterval: 0,
			wantErr:        ErrInvalidRefillInterval,
		},
		{
			name:           "negative refill interval",
			client:         client,
			maxTokens:      10,
			refillInterval: -time.Second,
			wantErr:        ErrInvalidRefillInterval,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend, err := NewRedisSlidingWindowCounter(tt.client, tt.maxTokens, tt.refillInterval)
			if err != tt.wantErr {
				t.Errorf("NewRedisSlidingWindowCounter() error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr != nil && backend != nil {
				t.Error("expected nil backend when error is returned")
			}
			if tt.wantErr == nil && backend == nil {
				t.Error("expected non-nil backend when no error")
			}
		})
	}
}

func TestNewRedisSWC_ReturnsNonNil(t *testing.T) {
	backend, _ := newTestRedisSWC(t, 10, time.Second)

	if backend == nil {
		t.Fatal("expected non-nil RedisSlidingWindowCounter")
	}
	if backend.client == nil {
		t.Fatal("expected non-nil Redis client in backend")
	}
	if backend.script == nil {
		t.Fatal("expected non-nil Lua script in backend")
	}
	if backend.maxTokens != 10 {
		t.Fatalf("expected maxTokens 10, got %d", backend.maxTokens)
	}
	if backend.refillInterval != time.Second {
		t.Fatalf("expected refillInterval 1s, got %v", backend.refillInterval)
	}
}

// --- AllowN Stub Behavior ---
// Note: The current AllowN implementation is a stub that always returns Result{}.
// These tests validate the stub behavior. Once the Lua script is implemented,
// these tests should be updated to match actual sliding window counter semantics.

func TestRedisSWCAllow_StubReturnsDefaultResult(t *testing.T) {
	backend, _ := newTestRedisSWC(t, 10, time.Second)

	res, err := backend.AllowN(context.Background(), "key1", 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Stub returns zero-value Result.
	expected := Result{}
	if res != expected {
		t.Fatalf("expected default Result %+v, got %+v", expected, res)
	}
}

func TestRedisSWCAllow_StubMultipleCallsSameKey(t *testing.T) {
	backend, _ := newTestRedisSWC(t, 5, time.Second)
	ctx := context.Background()

	// Stub should return the same default result regardless of call count.
	for i := range 10 {
		res, err := backend.AllowN(ctx, "key1", 1)
		if err != nil {
			t.Fatalf("request %d: unexpected error: %v", i, err)
		}
		if res != (Result{}) {
			t.Fatalf("request %d: expected default Result, got %+v", i, res)
		}
	}
}

func TestRedisSWCAllow_StubDifferentKeys(t *testing.T) {
	backend, _ := newTestRedisSWC(t, 5, time.Second)
	ctx := context.Background()

	keys := []string{"key1", "key2", "key3"}
	for _, key := range keys {
		res, err := backend.AllowN(ctx, key, 1)
		if err != nil {
			t.Fatalf("key %s: unexpected error: %v", key, err)
		}
		if res != (Result{}) {
			t.Fatalf("key %s: expected default Result, got %+v", key, res)
		}
	}
}

func TestRedisSWCAllow_StubWithCancelledContext(t *testing.T) {
	backend, _ := newTestRedisSWC(t, 10, time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Stub doesn't use context, so cancelled context should not cause error.
	res, err := backend.AllowN(ctx, "key1", 1)
	if err != nil {
		t.Fatalf("unexpected error with cancelled context: %v", err)
	}
	if res != (Result{}) {
		t.Fatalf("expected default Result, got %+v", res)
	}
}

func TestRedisSWCAllow_StubWithLargeCost(t *testing.T) {
	backend, _ := newTestRedisSWC(t, 10, time.Second)

	// Stub should handle any cost value without errors.
	res, err := backend.AllowN(context.Background(), "key1", 999999)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res != (Result{}) {
		t.Fatalf("expected default Result, got %+v", res)
	}
}

func TestRedisSWCAllow_StubWithZeroCost(t *testing.T) {
	backend, _ := newTestRedisSWC(t, 10, time.Second)

	res, err := backend.AllowN(context.Background(), "key1", 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res != (Result{}) {
		t.Fatalf("expected default Result, got %+v", res)
	}
}

// --- Backend Interface Compliance ---

func TestRedisSWC_ImplementsBackendInterface(t *testing.T) {
	backend, _ := newTestRedisSWC(t, 10, time.Second)

	var _ Backend = backend
}
