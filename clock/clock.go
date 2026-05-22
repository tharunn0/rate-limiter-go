package clock

import "time"

// Clock defines the interface for retrieving the current time.
type Clock interface {
	Now() time.Time
}

// RealClock is a Clock implementation that uses the actual system time.
type RealClock struct{}

// NewRealClock creates and returns a new Clock that uses the system time.
func NewRealClock() Clock {
	return &RealClock{}
}

// Now returns the current system time.
func (r *RealClock) Now() time.Time { return time.Now() }

// Mock is a Clock implementation that provides controllable time for testing.
type Mock struct {
	t time.Time
}

// NewMockClock creates and returns a Mock clock initialized to the given time.
func NewMockClock(t time.Time) Clock {
	return &Mock{t: t}
}

// Now returns the current mocked time.
func (m *Mock) Now() time.Time { return m.t }

// Advance moves the mocked time forward by the specified duration.
func (m *Mock) Advance(d time.Duration) { m.t = m.t.Add(d) }
