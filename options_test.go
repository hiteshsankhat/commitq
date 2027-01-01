package commitq

import (
	"strings"
	"testing"
)

type testArgs struct {
	UserID int64 `json:"user_id"`
}

func (testArgs) Kind() string { return "test" }

// kindArgs is a job whose kind is its own value.
type kindArgs string

func (k kindArgs) Kind() string { return string(k) }

// pointerArgs has a pointer method, so a nil pointer is a usable JobArgs.
type pointerArgs struct{}

func (*pointerArgs) Kind() string { return "pointer" }

// unencodableArgs can't become JSON, because channels are not supported.
type unencodableArgs struct {
	Ch chan int
}

func (unencodableArgs) Kind() string { return "unencodable" }

func TestNewInsertParams_Invalid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		args    JobArgs
		opts    Options
		wantErr string
	}{
		{"nil args", nil, Options{}, "job args must not be nil"},
		{"nil pointer args", (*pointerArgs)(nil), Options{}, "must not be null"},
		{"args that can't become JSON", unencodableArgs{}, Options{}, "encode unencodable args"},
		{"empty kind", kindArgs(""), Options{}, "job kind must not be empty"},
		{"long kind", kindArgs(strings.Repeat("k", 256)), Options{}, "job kind must be at most 255 bytes"},
		{"long queue", testArgs{}, Options{Queue: strings.Repeat("q", 256)}, "queue must be at most 255 bytes"},
		{"invalid UTF-8 in queue", testArgs{}, Options{Queue: "a\xff"}, "queue must be valid UTF-8"},
		{"long unique key", testArgs{}, Options{UniqueKey: strings.Repeat("u", 1001)}, "unique key must be at most 1000 bytes"},
		{"zero byte in unique key", testArgs{}, Options{UniqueKey: "a\x00b"}, "unique key must not contain a zero byte"},
		{"negative max attempts", testArgs{}, Options{MaxAttempts: -1}, "max attempts must not be negative"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := newInsertParams(tt.args, tt.opts)
			if err == nil {
				t.Fatalf("got no error, want one containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("got error %q, want one containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestNewInsertParams_Defaults(t *testing.T) {
	t.Parallel()

	got, err := newInsertParams(testArgs{UserID: 42}, Options{})
	if err != nil {
		t.Fatalf("newInsertParams: %v", err)
	}

	if got.queue != "default" {
		t.Errorf("got queue %q, want %q", got.queue, "default")
	}
	if got.kind != "test" {
		t.Errorf("got kind %q, want %q", got.kind, "test")
	}
	if want := `{"user_id":42}`; string(got.payload) != want {
		t.Errorf("got payload %s, want %s", got.payload, want)
	}
	if got.priority != 0 {
		t.Errorf("got priority %d, want 0", got.priority)
	}
	if got.maxAttempts != 10 {
		t.Errorf("got max attempts %d, want 10", got.maxAttempts)
	}
	if got.runAt != nil {
		t.Errorf("got run time %v, want nil", got.runAt)
	}
	if got.uniqueKey != nil {
		t.Errorf("got unique key %q, want nil", *got.uniqueKey)
	}
}
