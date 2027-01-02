package commitq

import "time"

const (
	firstRetryDelay = time.Second
	maxRetryDelay   = time.Hour
)

// backoff returns how long to wait after the given attempt failed. The delay
// starts at one second and doubles with each attempt, up to one hour, plus or
// minus 20%. random must be at least 0 and less than 1.
func backoff(attempt int, random float64) time.Duration {
	// Stopping at the maximum also prevents overflow at high attempt numbers.
	delay := firstRetryDelay
	for i := 1; i < attempt && delay < maxRetryDelay; i++ {
		delay *= 2
	}
	// Add jitter after the limit, so jobs at the maximum don't all retry at the
	// same moment.
	return jitter(min(delay, maxRetryDelay), random)
}

// jitter changes d by up to 20% in either direction. random must be at least 0
// and less than 1, and 0.5 leaves d unchanged.
func jitter(d time.Duration, random float64) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*random))
}
