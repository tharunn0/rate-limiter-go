package valve

import "errors"

var (
	// ErrBackendRequired is returned when a Limiter is created without a Backend.
	ErrBackendRequired = errors.New("valve: backend is required")

	// ErrInvalidRate is returned when the rate is less than or equal to zero.
	ErrInvalidRate = errors.New("rate must be greater than zero")

	// ErrInvalidMaxTokens is returned when the maximum tokens is less than or equal to zero.
	ErrInvalidMaxTokens = errors.New("maxTokens must be greater than zero")

	// ErrInvalidRefillInterval is returned when the refill interval is less than or equal to zero.
	ErrInvalidRefillInterval = errors.New("refillInterval must be greater than zero")

	// ErrRateTooHigh is returned when the rate is too high for the refill interval (resulting in a zero token interval).
	ErrRateTooHigh = errors.New("rate is too high for the refill interval")

	// ErrInvalidStalePeriod is returned when the stale period is less than or equal to zero.
	ErrInvalidStalePeriod = errors.New("stalePeriod must be greater than zero")
)
