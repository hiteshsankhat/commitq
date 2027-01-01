package commitq

import (
	"context"
	"encoding/json"
	"fmt"
)

// Handle registers fn to run jobs of T's kind. Register all handlers before
// starting the worker.
//
// A job can run more than once, so fn must be idempotent: running it twice must
// have the same effect as running it once. If fn returns an error, the attempt
// has failed.
//
// Handle panics if fn is nil, if the kind is empty, or if the kind already has
// a handler. The kind is read from the zero value of T, so it must not depend
// on the job's data.
func Handle[T JobArgs](w *Worker, fn func(ctx context.Context, job Job[T]) error) {
	if fn == nil {
		panic("commitq: handler must not be nil")
	}
	var zero T
	kind := zero.Kind()
	if kind == "" {
		panic(fmt.Sprintf("commitq: %T has an empty job kind", zero))
	}
	if _, exists := w.handlers[kind]; exists {
		panic(fmt.Sprintf("commitq: job kind %q already has a handler", kind))
	}

	if w.handlers == nil {
		w.handlers = make(map[string]handlerFunc)
	}
	w.handlers[kind] = func(ctx context.Context, job claimedJob) error {
		var args T
		if err := json.Unmarshal(job.Payload, &args); err != nil {
			return fmt.Errorf("decode %s args: %w", kind, err)
		}
		return fn(ctx, Job[T]{
			ID:          job.ID,
			Attempt:     job.Attempt,
			MaxAttempts: job.MaxAttempts,
			Args:        args,
		})
	}
}
