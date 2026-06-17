package valve

import (
	"context"
	"time"

	"github.com/tharunn0/valve/clock"
	"github.com/tharunn0/valve/shard"
)

const (
	defaultLimit          = 100
	defaultWindowSize     = time.Second
	defaultPrecision      = 100 * time.Millisecond // 1/10 of default window size
	defaultStalePeriodSWC = 5 * time.Minute
)

// memorySlidingWindowCounter is an in-memory implementation of the Backend interface
// using the sliding window counter algorithm.
type memorySlidingWindowCounter struct {
	limit      int64
	windowSize time.Duration
	precision  time.Duration

	windows     *shard.Map[*dualWindow]
	stalePeriod time.Duration

	clock clock.Clock

	stopJanitor chan struct{}
}

type dualWindow struct {
	prevCount int64
	currCount int64
	currStart time.Time
	prevStart time.Time

	lastSeen time.Time
}

type swcOption func(*memorySlidingWindowCounter)

func WithSWCLimit(limit int64) swcOption {
	return func(m *memorySlidingWindowCounter) {
		m.limit = limit
	}
}

func WithSWCWindowSize(windowSize time.Duration) swcOption {
	return func(m *memorySlidingWindowCounter) {
		m.windowSize = windowSize
	}
}

func WithSWCPrecision(precision time.Duration) swcOption {
	return func(m *memorySlidingWindowCounter) {
		m.precision = precision
	}
}

func WithSWCStalePeriod(stalePeriod time.Duration) swcOption {
	return func(m *memorySlidingWindowCounter) {
		m.stalePeriod = stalePeriod
	}
}

func WithMemorySWCClock(clock clock.Clock) swcOption {
	return func(m *memorySlidingWindowCounter) {
		m.clock = clock
	}
}

func NewMemorySlidingWindowCounter(options ...swcOption) (Backend, error) {

	m := &memorySlidingWindowCounter{
		windows:     shard.NewMap[*dualWindow](),
		limit:       defaultLimit,
		windowSize:  defaultWindowSize,
		precision:   defaultPrecision,
		stalePeriod: defaultStalePeriodSWC,

		clock:       clock.NewReal(),
		stopJanitor: make(chan struct{}),
	}

	for _, option := range options {
		option(m)
	}

	if m.limit <= 0 {
		return nil, ErrInvalidRate
	}
	if m.stalePeriod <= 0 {
		return nil, ErrInvalidStalePeriod
	}

	if m.precision <= 0 || m.precision >= m.windowSize {
		m.precision = m.windowSize / 10
		if m.precision == 0 {
			m.precision = 100 * time.Millisecond
		}
	}

	go m.janitor()

	return m, nil
}

// AllowN checks if a request is permitted for the given key using a sliding window counter with weighted dual window approach.
func (m *memorySlidingWindowCounter) AllowN(ctx context.Context, key string, n int64) (Result, error) {
	now := m.clock.Now()
	currWindowStart := now.Truncate(m.windowSize)

	// Get the shard and lock it to ensure thread-safety for map access and window updates.
	s := m.windows.GetShard(key)
	s.Lock()
	defer s.Unlock()

	w, exists := s.Entries[key]
	if !exists {
		w = &dualWindow{
			currStart: currWindowStart,
			lastSeen:  now,
		}
		s.Entries[key] = w
	}

	if currWindowStart.After(w.currStart) {
		if currWindowStart.Equal(w.currStart.Add(m.windowSize)) {
			w.prevCount = w.currCount
			w.prevStart = w.currStart
		} else {
			w.prevCount = 0
			w.prevStart = time.Time{}
		}
		w.currCount = 0
		w.currStart = currWindowStart
	}

	elapsedInWindow := now.Sub(w.currStart)
	weight := float64(m.windowSize-elapsedInWindow) / float64(m.windowSize)

	weightedCount := int64(float64(w.prevCount)*weight) + w.currCount

	if n < 0 || n > m.limit || weightedCount > m.limit-n {
		remaining := m.limit - weightedCount
		if remaining < 0 {
			remaining = 0
		}

		retryAfter := m.calcRetryAfter(w, n, elapsedInWindow)

		return Result{
			Allow:      false,
			Remaining:  remaining,
			RetryAfter: retryAfter,
		}, nil
	}

	w.currCount += n
	w.lastSeen = now

	newWeightedCount := weightedCount + n
	remaining := m.limit - newWeightedCount
	if remaining < 0 {
		remaining = 0
	}

	return Result{
		Allow:      true,
		Remaining:  remaining,
		RetryAfter: 0,
	}, nil
}

func (m *memorySlidingWindowCounter) calcRetryAfter(w *dualWindow, n int64, elapsedInWindow time.Duration) time.Duration {
	if w.prevCount == 0 {
		return m.windowSize - elapsedInWindow
	}

	headroom := m.limit - w.currCount - n

	if headroom >= 0 {
		return 0
	}

	neededDecay := float64(-headroom) * float64(m.windowSize) / float64(w.prevCount)
	targetElapsed := float64(m.windowSize) - neededDecay

	waitDuration := time.Duration(targetElapsed) - elapsedInWindow
	if waitDuration < 0 {
		return 0
	}
	if waitDuration > m.windowSize {
		return m.windowSize
	}

	return waitDuration
}

func (m *memorySlidingWindowCounter) janitor() {
	ticker := time.NewTicker(m.stalePeriod / 2)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.evictStale()
		case <-m.stopJanitor:
			return
		}
	}
}

func (m *memorySlidingWindowCounter) evictStale() {
	cutoff := m.clock.Now().Add(-m.stalePeriod)
	numShards := m.windows.NumShards()
	for i := 0; i < numShards; i++ {
		s := m.windows.GetShardByIndex(i)
		s.Lock()
		for key, w := range s.Entries {
			if w.lastSeen.Before(cutoff) {
				delete(s.Entries, key)
			}
		}
		s.Unlock()
	}
}

func (m *memorySlidingWindowCounter) Close() {
	close(m.stopJanitor)
}
