package commitq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestHandle_PassesJob(t *testing.T) {
	t.Parallel()

	var got Job[testArgs]
	w := &Worker{}
	Handle(w, func(_ context.Context, job Job[testArgs]) error {
		got = job
		return nil
	})

	err := w.handlers["test"](t.Context(), claimedJob{
		ID:          7,
		Kind:        "test",
		Payload:     json.RawMessage(`{"user_id": 42}`),
		Attempt:     2,
		MaxAttempts: 5,
	})
	if err != nil {
		t.Fatalf("handler: %v", err)
	}
	want := Job[testArgs]{ID: 7, Attempt: 2, MaxAttempts: 5, Args: testArgs{UserID: 42}}
	if got != want {
		t.Errorf("got job %+v, want %+v", got, want)
	}
}

func TestHandle_ReturnsHandlerError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("mail server is down")
	w := &Worker{}
	Handle(w, func(context.Context, Job[testArgs]) error {
		return wantErr
	})

	err := w.handlers["test"](t.Context(), claimedJob{Payload: json.RawMessage(`{}`)})
	if !errors.Is(err, wantErr) {
		t.Errorf("got error %v, want %v", err, wantErr)
	}
}

func TestHandle_InvalidPayload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		payload string
	}{
		{"broken JSON", `{"user_id":`},
		{"wrong type", `{"user_id": "secret"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			called := false
			w := &Worker{}
			Handle(w, func(context.Context, Job[testArgs]) error {
				called = true
				return nil
			})

			err := w.handlers["test"](t.Context(), claimedJob{Payload: json.RawMessage(tt.payload)})
			if err == nil {
				t.Fatal("got no error for an invalid payload")
			}
			if !strings.Contains(err.Error(), "decode test args") {
				t.Errorf("got error %q, want it to name the job kind", err)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Errorf("error %q contains payload data", err)
			}
			if called {
				t.Error("the handler was called with an invalid payload")
			}
		})
	}
}

// requirePanic checks that fn panics with a message containing want.
func requirePanic(t *testing.T, want string, fn func()) {
	t.Helper()

	defer func() {
		t.Helper()
		got := recover()
		if got == nil {
			t.Fatalf("got no panic, want one containing %q", want)
		}
		if message := fmt.Sprint(got); !strings.Contains(message, want) {
			t.Errorf("got panic %q, want one containing %q", message, want)
		}
	}()
	fn()
}

func TestHandle_Panics(t *testing.T) {
	t.Parallel()

	t.Run("nil function", func(t *testing.T) {
		requirePanic(t, "handler must not be nil", func() {
			Handle[testArgs](&Worker{}, nil)
		})
	})

	t.Run("empty kind", func(t *testing.T) {
		requirePanic(t, "empty job kind", func() {
			Handle(&Worker{}, func(context.Context, Job[kindArgs]) error { return nil })
		})
	})

	t.Run("repeated kind", func(t *testing.T) {
		w := &Worker{}
		handler := func(context.Context, Job[testArgs]) error { return nil }
		Handle(w, handler)
		requirePanic(t, "already has a handler", func() {
			Handle(w, handler)
		})
	})
}
