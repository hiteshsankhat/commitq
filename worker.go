package commitq

import "context"

// handlerFunc runs one claimed job. It hides the job's argument type, so
// handlers for different kinds can share one map.
type handlerFunc func(ctx context.Context, job claimedJob) error

// Worker runs jobs with the handlers registered by Handle.
type Worker struct {
	handlers map[string]handlerFunc // by job kind
}
