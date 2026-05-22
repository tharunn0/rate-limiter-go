package valve

import (
	"context"
	"sync"
	"testing"
	"time"
)

// newTestMemorySWC is a test helper that creates a memorySlidingWindowCounter
// and fails the test immediately if the constructor returns an error.
func newTestMemorySWC(t *testing.T, limit int64, windowSize, precision, stalePeriod time.Duration) Backend {
	t.Helper()

	backend, err := NewMemorySlidingWindowCounter(
		WithSWCLimit(limit),
		WithSWCWindowSize(windowSize),
		WithSWCPrecision(precision),
		WithSWCStalePeriod(stalePeriod),
	)
	if err != nil {
		t.Fatalf("unexpected error creating MemorySlidingWindowCounter: %v", err)
	}

	return backend
}

// newTestMemorySWCInternal returns the concrete *memorySlidingWindowCounter
// for tests that need access to internal fields.
func newTestMemorySWCInternal(t *testing.T, limit int64, windowSize, precision, stalePeriod time.Duration) *memorySlidingWindowCounter {
	t.Helper()

	backend := newTestMemorySWC(t, limit, windowSize, precision, stalePeriod)
	return backend.(*memorySlidingWindowCounter)
}

// --- Constructor Validation ---

func TestNewMemorySWC_Constructor(t *testing.T) {
	tests := []struct {
		name        string
		limit       int64
		windowSize  time.Duration
		precision   time.Duration
		stalePeriod time.Duration
		wantErr     error
	}{
		{
			name:        "valid parameters",
			limit:       100,
			windowSize:  time.Second,
			precision:   100 * time.Millisecond,
			stalePeriod: 5 * time.Minute,
			wantErr:     nil,
		},
		{
			name:        "zero limit",
			limit:       0,
			windowSize:  time.Second,
			precision:   100 * time.Millisecond,
			stalePeriod: 5 * time.Minute,
			wantErr:     ErrInvalidRate,
		},
		{
			name:        "negative limit",
			limit:       -10,
			windowSize:  time.Second,
			precision:   100 * time.Millisecond,
			stalePeriod: 5 * time.Minute,
			wantErr:     ErrInvalidRate,
		},
		{
			name:        "zero stale period",
			limit:       100,
			windowSize:  time.Second,
			precision:   100 * time.Millisecond,
			stalePeriod: 0,
			wantErr:     ErrInvalidStalePeriod,
		},
		{
			name:        "negative stale period",
			limit:       100,
			windowSize:  time.Second,
			precision:   100 * time.Millisecond,
			stalePeriod: -time.Minute,
			wantErr:     ErrInvalidStalePeriod,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend, err := NewMemorySlidingWindowCounter(
				WithSWCLimit(tt.limit),
				WithSWCWindowSize(tt.windowSize),
				WithSWCPrecision(tt.precision),
				WithSWCStalePeriod(tt.stalePeriod),
			)
			if err != tt.wantErr {
				t.Errorf("NewMemorySlidingWindowCounter() error = %v, wantErr %v", err, tt.wantErr)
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

func TestNewMemorySWC_PrecisionAutoCorrection(t *testing.T) {
	tests := []struct {
		name              string
		precision         time.Duration
		windowSize        time.Duration
		expectedPrecision time.Duration
	}{
		{
			name:              "zero precision auto-corrected to windowSize/10",
			precision:         0,
			windowSize:        time.Second,
			expectedPrecision: 100 * time.Millisecond,
		},
		{
			name:              "negative precision auto-corrected",
			precision:         -50 * time.Millisecond,
			windowSize:        time.Second,
			expectedPrecision: 100 * time.Millisecond,
		},
		{
			name:              "precision equal to windowSize auto-corrected",
			precision:         time.Second,
			windowSize:        time.Second,
			expectedPrecision: 100 * time.Millisecond,
		},
		{
			name:              "precision greater than windowSize auto-corrected",
			precision:         2 * time.Second,
			windowSize:        time.Second,
			expectedPrecision: 100 * time.Millisecond,
		},
		{
			name:              "valid precision preserved",
			precision:         200 * time.Millisecond,
			windowSize:        time.Second,
			expectedPrecision: 200 * time.Millisecond,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newTestMemorySWCInternal(t, 100, tt.windowSize, tt.precision, 5*time.Minute)
			defer m.Close()

			if m.precision != tt.expectedPrecision {
				t.Fatalf("expected precision %v, got %v", tt.expectedPrecision, m.precision)
			}
		})
	}
}

func TestNewMemorySWC_ReturnsNonNil(t *testing.T) {
	m := newTestMemorySWCInternal(t, 100, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer m.Close()

	if m == nil {
		t.Fatal("expected non-nil memorySlidingWindowCounter")
	}
	if m.windows == nil {
		t.Fatal("expected non-nil windows map")
	}
	if m.limit != 100 {
		t.Fatalf("expected limit 100, got %d", m.limit)
	}
	if m.windowSize != time.Second {
		t.Fatalf("expected windowSize 1s, got %v", m.windowSize)
	}
}

// --- Basic Allow Behavior ---

func TestSWCAllow_FirstRequestAllowed(t *testing.T) {
	backend := newTestMemorySWC(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()

	res, err := backend.AllowN(context.Background(), "key1", 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected request to be allowed")
	}
	if res.Remaining != 9 {
		t.Fatalf("expected 9 remaining, got %d", res.Remaining)
	}
	if res.RetryAfter != 0 {
		t.Fatalf("expected zero retryAfter, got %v", res.RetryAfter)
	}
}

func TestSWCAllow_ExhaustAllTokens(t *testing.T) {
	backend := newTestMemorySWC(t, 5, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()
	ctx := context.Background()

	for i := range 5 {
		res, err := backend.AllowN(ctx, "key1", 1)
		if err != nil {
			t.Fatalf("request %d: unexpected error: %v", i, err)
		}
		if !res.Allow {
			t.Fatalf("request %d: expected allowed", i)
		}
		expectedRemaining := 5 - (i + 1)
		if res.Remaining != int64(expectedRemaining) {
			t.Fatalf("request %d: expected %d remaining, got %d", i, expectedRemaining, res.Remaining)
		}
	}

	// The 6th request should be denied.
	res, err := backend.AllowN(ctx, "key1", 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Allow {
		t.Fatal("expected request to be denied after exhausting limit")
	}
	if res.Remaining != 0 {
		t.Fatalf("expected 0 remaining, got %d", res.Remaining)
	}
	if res.RetryAfter <= 0 {
		t.Fatalf("expected positive retryAfter, got %v", res.RetryAfter)
	}
}

func TestSWCAllow_CostGreaterThanOne(t *testing.T) {
	backend := newTestMemorySWC(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()

	res, err := backend.AllowN(context.Background(), "key1", 3)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected request to be allowed")
	}
	if res.Remaining != 7 {
		t.Fatalf("expected 7 remaining, got %d", res.Remaining)
	}
}

func TestSWCAllow_CostExceedsAvailable(t *testing.T) {
	m := newTestMemorySWCInternal(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer m.Close()
	ctx := context.Background()

	// Consume 8 of 10.
	m.AllowN(ctx, "key1", 8)

	// Now request cost=5, but only 2 remain.
	res, err := m.AllowN(ctx, "key1", 5)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Allow {
		t.Fatal("expected request to be denied")
	}
	if res.Remaining != 2 {
		t.Fatalf("expected 2 remaining, got %d", res.Remaining)
	}
	if res.RetryAfter <= 0 {
		t.Fatal("expected positive retryAfter when denied")
	}
}

func TestSWCAllow_CostEqualToLimit(t *testing.T) {
	backend := newTestMemorySWC(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()
	ctx := context.Background()

	res, err := backend.AllowN(ctx, "key1", 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected request to be allowed")
	}
	if res.Remaining != 0 {
		t.Fatalf("expected 0 remaining, got %d", res.Remaining)
	}

	// Next request should be denied.
	res, _ = backend.AllowN(ctx, "key1", 1)
	if res.Allow {
		t.Fatal("expected request to be denied after full depletion")
	}
}

func TestSWCAllow_CostExceedsLimit(t *testing.T) {
	backend := newTestMemorySWC(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()
	ctx := context.Background()

	res, err := backend.AllowN(ctx, "key1", 15)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Allow {
		t.Fatal("expected request to be denied when cost > limit")
	}
	if res.RetryAfter <= 0 {
		t.Fatal("expected positive retryAfter for impossible cost")
	}
}

// --- Window Sliding Behavior ---

func TestSWCAllow_WindowSlideAdjacentWindow(t *testing.T) {
	m := newTestMemorySWCInternal(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer m.Close()
	ctx := context.Background()

	// Consume 5 in the current window.
	m.AllowN(ctx, "key1", 5)

	// Simulate advancing to the next adjacent window.
	s := m.windows.GetShard("key1")
	s.Lock()
	w := s.Entries["key1"]
	w.currStart = w.currStart.Add(-m.windowSize)
	s.Unlock()

	// After sliding, prevCount should absorb the old currCount.
	// The new currCount should be 0, so we should be able to allow requests
	// (weighted by prev contribution).
	res, err := m.AllowN(ctx, "key1", 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected request to be allowed after window slide")
	}
}

func TestSWCAllow_WindowSlideWithLargeGap(t *testing.T) {
	m := newTestMemorySWCInternal(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer m.Close()
	ctx := context.Background()

	// Exhaust the limit.
	m.AllowN(ctx, "key1", 10)

	// Move the window start back by 3 windows to simulate a large gap.
	s := m.windows.GetShard("key1")
	s.Lock()
	w := s.Entries["key1"]
	w.currStart = w.currStart.Add(-3 * m.windowSize)
	s.Unlock()

	// After a large gap, history is discarded; limit should be fully available.
	res, err := m.AllowN(ctx, "key1", 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected request to be allowed after large gap reset")
	}
	if res.Remaining != 0 {
		t.Fatalf("expected 0 remaining, got %d", res.Remaining)
	}
}

func TestSWCAllow_PrevWindowContributesToCount(t *testing.T) {
	// Use a 1-hour window so we'll never cross a window boundary during the test.
	m := newTestMemorySWCInternal(t, 10, time.Hour, time.Minute, 5*time.Minute)
	defer m.Close()
	ctx := context.Background()

	// Consume all 10 within the current window.
	for i := range 10 {
		res, err := m.AllowN(ctx, "key1", 1)
		if err != nil {
			t.Fatalf("request %d: unexpected error: %v", i, err)
		}
		if !res.Allow {
			t.Fatalf("request %d: expected allowed", i)
		}
	}

	// The 11th should be denied since currCount=10 already fills the limit.
	res, _ := m.AllowN(ctx, "key1", 1)
	if res.Allow {
		t.Fatal("expected request denied when current window count fills the limit")
	}
	if res.Remaining != 0 {
		t.Fatalf("expected 0 remaining, got %d", res.Remaining)
	}
}

// --- Key Isolation ---

func TestSWCAllow_DifferentKeysAreIsolated(t *testing.T) {
	backend := newTestMemorySWC(t, 5, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()
	ctx := context.Background()

	// Exhaust key1.
	backend.AllowN(ctx, "key1", 5)

	// key2 should be unaffected.
	res, err := backend.AllowN(ctx, "key2", 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected key2 to be allowed; it should be independent of key1")
	}
	if res.Remaining != 4 {
		t.Fatalf("expected 4 remaining for key2, got %d", res.Remaining)
	}
}

// --- Concurrency ---

func TestSWCAllow_ConcurrentAccess(t *testing.T) {
	backend := newTestMemorySWC(t, 50, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()
	ctx := context.Background()

	var (
		wg           sync.WaitGroup
		mu           sync.Mutex
		allowedCount int64
		deniedCount  int64
	)

	goroutines := 100
	limit := int64(50)
	wg.Add(goroutines)

	for range goroutines {
		go func() {
			defer wg.Done()
			res, err := backend.AllowN(ctx, "concurrent-key", 1)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}
			mu.Lock()
			if res.Allow {
				allowedCount++
			} else {
				deniedCount++
			}
			mu.Unlock()
		}()
	}

	wg.Wait()

	if allowedCount != limit {
		t.Fatalf("expected %d allowed, got %d", limit, allowedCount)
	}
	expectedDenied := int64(goroutines) - limit
	if deniedCount != expectedDenied {
		t.Fatalf("expected %d denied, got %d", expectedDenied, deniedCount)
	}
}

func TestSWCAllow_ConcurrentDifferentKeys(t *testing.T) {
	backend := newTestMemorySWC(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()
	ctx := context.Background()

	var wg sync.WaitGroup
	keys := []string{"user:1", "user:2", "user:3", "user:4", "user:5"}
	requestsPerKey := 10

	wg.Add(len(keys) * requestsPerKey)

	for _, key := range keys {
		for range requestsPerKey {
			go func(k string) {
				defer wg.Done()
				_, err := backend.AllowN(ctx, k, 1)
				if err != nil {
					t.Errorf("unexpected error for key %s: %v", k, err)
				}
			}(key)
		}
	}

	wg.Wait()

	// All tokens should be exhausted for each key.
	for _, key := range keys {
		res, _ := backend.AllowN(ctx, key, 1)
		if res.Allow {
			t.Fatalf("expected key %s to be exhausted, but got allowed with %d remaining", key, res.Remaining)
		}
	}
}

// --- Janitor Cleanup ---

func TestSWCJanitor_CleansUpStaleWindows(t *testing.T) {
	m := newTestMemorySWCInternal(t, 10, time.Second, 100*time.Millisecond, 200*time.Millisecond)
	defer m.Close()
	ctx := context.Background()

	m.AllowN(ctx, "stale-key", 1)

	s := m.windows.GetShard("stale-key")
	s.Lock()
	if _, ok := s.Entries["stale-key"]; !ok {
		s.Unlock()
		t.Fatal("expected window to exist after AllowN")
	}
	s.Unlock()

	// Wait for janitor to run (stalePeriod + janitor interval + buffer).
	time.Sleep(m.stalePeriod + m.stalePeriod/2 + 50*time.Millisecond)

	s.Lock()
	_, exists := s.Entries["stale-key"]
	s.Unlock()

	if exists {
		t.Fatal("expected stale window to be cleaned up by janitor")
	}
}

func TestSWCJanitor_PreservesActiveWindows(t *testing.T) {
	m := newTestMemorySWCInternal(t, 100, time.Second, 100*time.Millisecond, 300*time.Millisecond)
	defer m.Close()
	ctx := context.Background()

	m.AllowN(ctx, "active-key", 1)

	time.Sleep(100 * time.Millisecond)
	m.AllowN(ctx, "active-key", 1)
	time.Sleep(100 * time.Millisecond)

	s := m.windows.GetShard("active-key")
	s.Lock()
	_, exists := s.Entries["active-key"]
	s.Unlock()

	if !exists {
		t.Fatal("expected active window to be preserved by janitor")
	}
}

func TestSWCJanitor_SelectiveCleanup(t *testing.T) {
	m := newTestMemorySWCInternal(t, 10, time.Second, 100*time.Millisecond, 200*time.Millisecond)
	defer m.Close()
	ctx := context.Background()

	m.AllowN(ctx, "stale-key", 1)
	m.AllowN(ctx, "fresh-key", 1)

	time.Sleep(m.stalePeriod + m.stalePeriod/2 + 50*time.Millisecond)

	// Refresh one of them.
	m.AllowN(ctx, "fresh-key", 1)

	time.Sleep(m.stalePeriod/2 + 50*time.Millisecond)

	staleShard := m.windows.GetShard("stale-key")
	staleShard.Lock()
	_, staleExists := staleShard.Entries["stale-key"]
	staleShard.Unlock()

	freshShard := m.windows.GetShard("fresh-key")
	freshShard.Lock()
	_, freshExists := freshShard.Entries["fresh-key"]
	freshShard.Unlock()

	if staleExists {
		t.Fatal("expected stale-key to be cleaned up")
	}
	if !freshExists {
		t.Fatal("expected fresh-key to be preserved")
	}
}

func TestSWCAllow_WindowRecreatedAfterJanitorCleanup(t *testing.T) {
	m := newTestMemorySWCInternal(t, 5, time.Second, 100*time.Millisecond, 200*time.Millisecond)
	defer m.Close()
	ctx := context.Background()

	m.AllowN(ctx, "key1", 5)

	time.Sleep(m.stalePeriod + m.stalePeriod/2 + 50*time.Millisecond)

	// A new request should create a fresh window with full limit.
	res, err := m.AllowN(ctx, "key1", 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected request to be allowed on a fresh window")
	}
	if res.Remaining != 4 {
		t.Fatalf("expected 4 remaining on fresh window, got %d", res.Remaining)
	}
}

// --- Close ---

func TestSWC_CloseStopsJanitor(t *testing.T) {
	m := newTestMemorySWCInternal(t, 10, time.Second, 100*time.Millisecond, 100*time.Millisecond)

	// Close should not panic.
	m.Close()

	// AllowN should still work after Close (janitor just stops, no crash).
	res, err := m.AllowN(context.Background(), "key1", 1)
	if err != nil {
		t.Fatalf("unexpected error after Close: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected request to be allowed after Close")
	}
}

// --- Edge Cases ---

func TestSWCAllow_NegativeCostDenied(t *testing.T) {
	backend := newTestMemorySWC(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()

	res, err := backend.AllowN(context.Background(), "key1", -1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Allow {
		t.Fatal("expected negative cost to be denied")
	}
}

func TestSWCAllow_MaxTokenOfOne(t *testing.T) {
	backend := newTestMemorySWC(t, 1, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()
	ctx := context.Background()

	res, _ := backend.AllowN(ctx, "key1", 1)
	if !res.Allow {
		t.Fatal("expected first request to be allowed")
	}
	if res.Remaining != 0 {
		t.Fatalf("expected 0 remaining, got %d", res.Remaining)
	}

	res, _ = backend.AllowN(ctx, "key1", 1)
	if res.Allow {
		t.Fatal("expected second request to be denied")
	}
	if res.RetryAfter <= 0 {
		t.Fatal("expected positive retryAfter")
	}
}

func TestSWCAllow_MultipleRapidRequests(t *testing.T) {
	backend := newTestMemorySWC(t, 100, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()
	ctx := context.Background()

	var lastRemaining int64
	for i := range 100 {
		res, _ := backend.AllowN(ctx, "burst", 1)
		if !res.Allow {
			t.Fatalf("request %d: expected allowed", i)
		}
		lastRemaining = res.Remaining
	}

	if lastRemaining != 0 {
		t.Fatalf("expected 0 remaining after 100 requests, got %d", lastRemaining)
	}

	res, _ := backend.AllowN(ctx, "burst", 1)
	if res.Allow {
		t.Fatal("expected 101st request to be denied")
	}
}

func TestSWCAllow_RetryAfterIsPositiveWhenDenied(t *testing.T) {
	m := newTestMemorySWCInternal(t, 5, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer m.Close()
	ctx := context.Background()

	m.AllowN(ctx, "key1", 5)

	res, _ := m.AllowN(ctx, "key1", 1)
	if res.Allow {
		t.Fatal("expected denied")
	}
	if res.RetryAfter <= 0 {
		t.Fatalf("expected positive retryAfter, got %v", res.RetryAfter)
	}
	if res.RetryAfter > m.windowSize {
		t.Fatalf("retryAfter %v should not exceed windowSize %v", res.RetryAfter, m.windowSize)
	}
}

func TestSWCAllow_ContextNotUsedButAccepted(t *testing.T) {
	backend := newTestMemorySWC(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	res, err := backend.AllowN(ctx, "key1", 1)
	if err != nil {
		t.Fatalf("unexpected error with cancelled context: %v", err)
	}
	if !res.Allow {
		t.Fatal("expected request to be allowed even with cancelled context")
	}
}

// --- Backend Interface Compliance ---

func TestMemorySWC_ImplementsBackendInterface(t *testing.T) {
	backend := newTestMemorySWC(t, 10, time.Second, 100*time.Millisecond, 5*time.Minute)
	defer backend.(*memorySlidingWindowCounter).Close()

	var _ Backend = backend
}
