package clock

import "time"

// Clock defines the interface for retrieving the current time.
type Clock interface {
	Now() time.Time
}

// Real is a Clock implementation that uses the actual system time.
type RealClock struct{}

// NewReal creates and returns a new Clock that uses the system time.
func NewReal() Clock {
	return &RealClock{}
}

// Now returns the current system time.
func (r *RealClock) Now() time.Time { return time.Now() }

// Mock is a Clock implementation that provides controllable time for testing.
type MockClock struct {
	t time.Time
}

// NewMock creates and returns a Mock clock initialized to the given time.
func NewMock(t time.Time) Clock {
	return &MockClock{t: t}
}

// Now returns the current mocked time.
func (m *MockClock) Now() time.Time { return m.t }

// Advance moves the mocked time forward by the specified duration.
func (m *MockClock) Advance(d time.Duration) { m.t = m.t.Add(d) }
