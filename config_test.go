package commitq

import (
	"strings"
	"testing"
	"time"
)

func TestConfig_Defaults(t *testing.T) {
	t.Parallel()

	queues := map[string]int{"default": 5}
	got, err := Config{Queues: queues}.withDefaults()
	if err != nil {
		t.Fatalf("withDefaults: %v", err)
	}

	durations := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"lease", got.Lease, 60 * time.Second},
		{"heartbeat interval", got.HeartbeatInterval, 20 * time.Second},
		{"recovery interval", got.RecoveryInterval, 15 * time.Second},
		{"poll interval", got.PollInterval, time.Second},
		{"shutdown timeout", got.ShutdownTimeout, 30 * time.Second},
	}
	for _, d := range durations {
		if d.got != d.want {
			t.Errorf("got %s %v, want %v", d.name, d.got, d.want)
		}
	}
	if got.Logger == nil {
		t.Error("got no logger")
	}

	queues["default"] = 99
	if got.Queues["default"] != 5 {
		t.Error("changing the caller's map changed the config")
	}
}

func TestConfig_Invalid(t *testing.T) {
	t.Parallel()

	queues := map[string]int{"default": 1}
	tests := []struct {
		name    string
		config  Config
		wantErr string
	}{
		{"no queues", Config{}, "at least one queue"},
		{"empty queue name", Config{Queues: map[string]int{"": 1}}, "queue name must not be empty"},
		{"invalid queue name", Config{Queues: map[string]int{"a\x00": 1}}, "zero byte"},
		{"zero concurrency", Config{Queues: map[string]int{"default": 0}}, "at least 1 job"},
		{"negative lease", Config{Queues: queues, Lease: -1}, "lease must not be negative"},
		{"negative poll interval", Config{Queues: queues, PollInterval: -1}, "poll interval must not be negative"},
		{"heartbeat equal to lease", Config{Queues: queues, Lease: time.Minute, HeartbeatInterval: time.Minute}, "must be shorter than the lease"},
		{"lease below default heartbeat", Config{Queues: queues, Lease: 10 * time.Second}, "must be shorter than the lease"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := NewWorker(nil, tt.config)
			if err == nil {
				t.Fatalf("got no error, want one containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("got error %q, want one containing %q", err, tt.wantErr)
			}
		})
	}
}
