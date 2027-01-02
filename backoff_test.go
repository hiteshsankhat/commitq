package commitq

import (
	"math"
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		attempt int
		want    time.Duration // before jitter
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{12, 2048 * time.Second},
		{13, time.Hour},
		{14, time.Hour},
		// Doubling without a limit would overflow from here on.
		{35, time.Hour},
		{65, time.Hour},
		{math.MaxInt, time.Hour},
	}

	largestRandom := math.Nextafter(1, 0)
	for _, tt := range tests {
		if got, want := backoff(tt.attempt, 0), tt.want*8/10; got != want {
			t.Errorf("attempt %d: got shortest delay %v, want %v", tt.attempt, got, want)
		}
		if got := backoff(tt.attempt, 0.5); got != tt.want {
			t.Errorf("attempt %d: got middle delay %v, want %v", tt.attempt, got, tt.want)
		}
		if got, limit := backoff(tt.attempt, largestRandom), tt.want*12/10; got <= tt.want || got > limit {
			t.Errorf("attempt %d: got longest delay %v, want more than %v and at most %v",
				tt.attempt, got, tt.want, limit)
		}
	}
}
