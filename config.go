package commitq

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"
)

const (
	defaultLease             = 60 * time.Second
	defaultHeartbeatInterval = 20 * time.Second
	defaultRecoveryInterval  = 15 * time.Second
	defaultPollInterval      = time.Second
	defaultShutdownTimeout   = 30 * time.Second
)

// Config holds the settings for a Worker. Only Queues is required. Other fields
// use their default when they are zero.
type Config struct {
	// Queues maps each queue name to the number of jobs that can run at once.
	Queues map[string]int

	// Lease is how long a worker owns a job before others can take it over.
	// The default is 60 seconds.
	Lease time.Duration

	// HeartbeatInterval is how often a running job's lease is extended. It must
	// be shorter than Lease. The default is 20 seconds.
	HeartbeatInterval time.Duration

	// RecoveryInterval is how often the worker looks for expired leases. The
	// default is 15 seconds.
	RecoveryInterval time.Duration

	// PollInterval is how long to wait before checking a queue again when it
	// has no more jobs. The default is 1 second.
	PollInterval time.Duration

	// ShutdownTimeout is how long running jobs can take to finish when the
	// worker stops. The default is 30 seconds.
	ShutdownTimeout time.Duration

	// Logger receives the worker's logs. The default is slog.Default().
	Logger *slog.Logger
}

// withDefaults checks the settings and returns a copy with defaults filled in.
func (c Config) withDefaults() (Config, error) {
	if len(c.Queues) == 0 {
		return Config{}, errors.New("at least one queue is required")
	}
	for name, concurrency := range c.Queues {
		if name == "" {
			return Config{}, errors.New("queue name must not be empty")
		}
		if err := validateText("queue name", name, maxQueueLength); err != nil {
			return Config{}, err
		}
		if concurrency < 1 {
			return Config{}, fmt.Errorf("queue %q must allow at least 1 job, got %d", name, concurrency)
		}
	}

	durations := []struct {
		name         string
		value        *time.Duration
		defaultValue time.Duration
	}{
		{"lease", &c.Lease, defaultLease},
		{"heartbeat interval", &c.HeartbeatInterval, defaultHeartbeatInterval},
		{"recovery interval", &c.RecoveryInterval, defaultRecoveryInterval},
		{"poll interval", &c.PollInterval, defaultPollInterval},
		{"shutdown timeout", &c.ShutdownTimeout, defaultShutdownTimeout},
	}
	for _, d := range durations {
		if *d.value < 0 {
			return Config{}, fmt.Errorf("%s must not be negative, got %v", d.name, *d.value)
		}
		if *d.value == 0 {
			*d.value = d.defaultValue
		}
	}
	// Checked after the defaults, so a short lease can't be combined with the
	// longer default heartbeat.
	if c.HeartbeatInterval >= c.Lease {
		return Config{}, fmt.Errorf("heartbeat interval %v must be shorter than the lease %v",
			c.HeartbeatInterval, c.Lease)
	}

	// Later changes to the caller's map must not affect a running worker.
	c.Queues = maps.Clone(c.Queues)
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c, nil
}
