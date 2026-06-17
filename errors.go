package valve

import "errors"

var (
	ErrBackendRequired = errors.New("valve: backend is required")

	ErrInvalidRate = errors.New("valve: rate must be greater than zero")

	ErrInvalidMaxTokens = errors.New("valve: maxTokens must be greater than zero")

	ErrInvalidRefillInterval = errors.New("valve: refillInterval must be greater than zero")

	ErrRateTooHigh = errors.New("valve: rate is too high for the refill interval")

	ErrInvalidStalePeriod = errors.New("valve: stalePeriod must be greater than zero")
)
