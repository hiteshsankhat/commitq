package commitq

import (
	"context"
	"crypto/rand"
	"fmt"
	mathrand "math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// saveTimeout is how long saving a job's result can take.
const saveTimeout = 10 * time.Second

// claimTimeout is how long one claim can take.
const claimTimeout = 10 * time.Second

// handlerFunc runs one claimed job. It hides the job's argument type, so
// handlers for different kinds can share one map.
type handlerFunc func(ctx context.Context, job claimedJob) error

// Worker runs jobs with the handlers registered by Handle. Create one with
// NewWorker.
type Worker struct {
	pool     *pgxpool.Pool
	config   Config
	handlers map[string]handlerFunc // by job kind
}

// NewWorker returns a worker that uses pool, or an error if config is invalid.
// The caller still owns the pool, and must not close it until Run returns.
func NewWorker(pool *pgxpool.Pool, config Config) (*Worker, error) {
	config, err := config.withDefaults()
	if err != nil {
		return nil, fmt.Errorf("commitq: worker config: %w", err)
	}
	return &Worker{pool: pool, config: config}, nil
}

// Run claims and runs jobs until ctx ends, and then returns nil. It waits for
// running handlers to return, so they should stop when their context ends.
func (w *Worker) Run(ctx context.Context) error {
	// A new ID for every run, so a restarted worker can't be mistaken for the
	// one that held a job before.
	workerID := rand.Text()

	var queues sync.WaitGroup
	for queue, concurrency := range w.config.Queues {
		queues.Go(func() {
			w.runQueue(ctx, workerID, queue, concurrency)
		})
	}
	queues.Wait()
	return nil
}

// runQueue runs jobs from one queue until ctx ends, and then waits for the
// running ones. It never claims more jobs than it has free slots.
func (w *Worker) runQueue(ctx context.Context, workerID, queue string, concurrency int) {
	slots := make(chan struct{}, concurrency)
	var jobs sync.WaitGroup
	defer jobs.Wait()

	for {
		free := takeSlots(ctx, slots)
		if free == 0 {
			return
		}

		// Don't cancel a claim when the worker stops. PostgreSQL may already have
		// saved it, and the jobs would stay running with no worker.
		claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claimTimeout)
		claimed, err := claimJobs(claimCtx, w.pool, queue, free, workerID, w.config.Lease)
		cancel()
		if err != nil {
			w.config.Logger.Error("could not claim jobs", "queue", queue, "error", err)
		}

		// Give back the slots that got no job.
		for range free - len(claimed) {
			<-slots
		}
		for _, job := range claimed {
			jobs.Go(func() {
				defer func() { <-slots }()
				w.runJob(ctx, workerID, job)
			})
		}

		// A full batch means more jobs may be ready, so claim again at once.
		// This also waits after an error, because nothing was claimed.
		if len(claimed) < free && !w.wait(ctx) {
			return
		}
	}
}

// takeSlots waits for one free slot, then takes all others that are free. It
// returns how many it took, or 0 if ctx ended.
func takeSlots(ctx context.Context, slots chan struct{}) int {
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return 0
	}
	// Both cases can be ready at once, and select then picks one at random.
	if ctx.Err() != nil {
		return 0
	}

	taken := 1
	for {
		select {
		case slots <- struct{}{}:
			taken++
		default:
			return taken
		}
	}
}

// wait pauses for the poll interval, plus or minus 20%, so that workers don't
// all poll at the same moment. It returns false if ctx ended.
func (w *Worker) wait(ctx context.Context) bool {
	timer := time.NewTimer(jitter(w.config.PollInterval, mathrand.Float64()))
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// runJob runs the handler for one job and saves the result. No transaction is
// open while the handler runs.
func (w *Worker) runJob(ctx context.Context, workerID string, job claimedJob) {
	// Never log the payload, because it can contain personal data.
	logger := w.config.Logger.With("job_id", job.ID, "kind", job.Kind, "attempt", job.Attempt)

	handlerErr := w.callHandler(ctx, job)

	// Save the result even if the worker is stopping. Otherwise, a finished job
	// would run again.
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancel()

	var saved bool
	var err error
	if handlerErr == nil {
		saved, err = completeJob(saveCtx, w.pool, workerID, job)
	} else {
		logger.Warn("job attempt failed, see last_error")
		delay := backoff(job.Attempt, mathrand.Float64())
		saved, err = failJob(saveCtx, w.pool, workerID, job, handlerErr.Error(), delay)
	}

	switch {
	case err != nil:
		logger.Error("could not save job result", "error", err)
	case !saved:
		logger.Warn("lease was lost, job result dropped")
	}
}

func (w *Worker) callHandler(ctx context.Context, job claimedJob) error {
	handler, ok := w.handlers[job.Kind]
	if !ok {
		return fmt.Errorf("no handler for job kind %q", job.Kind)
	}
	return handler(ctx, job)
}
