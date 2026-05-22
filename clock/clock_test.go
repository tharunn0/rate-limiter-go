package clock

import (
	"testing"
	"time"
)

func TestRealClock(t *testing.T) {
	c := NewRealClock()
	if c == nil {
		t.Fatal("NewRealClock() returned nil")
	}

	// Verify the type of the returned clock
	if _, ok := c.(*RealClock); !ok {
		t.Errorf("NewRealClock() did not return a *RealClock, got %T", c)
	}

	t1 := c.Now()
	t2 := time.Now()

	// Ensure Now() returns a time very close to time.Now()
	diff := t2.Sub(t1)
	if diff < 0 {
		diff = -diff
	}
	if diff > time.Second {
		t.Errorf("RealClock.Now() = %v, time.Now() = %v, difference of %v is too large", t1, t2, diff)
	}
}

func TestMockClock(t *testing.T) {
	initial := time.Date(2026, time.May, 22, 12, 0, 0, 0, time.UTC)
	c := NewMockClock(initial)
	if c == nil {
		t.Fatal("NewMockClock() returned nil")
	}

	// Verify type
	mock, ok := c.(*Mock)
	if !ok {
		t.Fatalf("NewMockClock() did not return a *Mock clock, got %T", c)
	}

	// Test Now()
	if got := mock.Now(); !got.Equal(initial) {
		t.Errorf("Mock.Now() = %v, want %v", got, initial)
	}

	// Test Advance()
	duration := 5 * time.Minute
	mock.Advance(duration)

	expected := initial.Add(duration)
	if got := mock.Now(); !got.Equal(expected) {
		t.Errorf("After Advance(%v), Mock.Now() = %v, want %v", duration, got, expected)
	}

	// Test negative Advance()
	mock.Advance(-10 * time.Minute)
	expected = expected.Add(-10 * time.Minute)
	if got := mock.Now(); !got.Equal(expected) {
		t.Errorf("After negative Advance, Mock.Now() = %v, want %v", got, expected)
	}
}
