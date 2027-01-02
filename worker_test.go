package commitq

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hiteshsankhat/commitq/internal/testdb"
)

const testTimeout = 10 * time.Second

// newTestWorker returns a fast-polling worker for the default queue.
func newTestWorker(t *testing.T, pool *pgxpool.Pool, concurrency int, logs slog.Handler) *Worker {
	t.Helper()

	w, err := NewWorker(pool, Config{
		Queues:       map[string]int{"default": concurrency},
		PollInterval: 10 * time.Millisecond,
		Logger:       slog.New(logs),
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	return w
}

// startWorker runs w in the background. The returned function stops it and
// waits for Run to return. It is also called when the test ends.
func startWorker(t *testing.T, w *Worker) (stop func()) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(testTimeout):
			t.Error("Run did not return after its context ended")
		}
	})
	t.Cleanup(stop)
	return stop
}

func countJobsInState(t *testing.T, pool *pgxpool.Pool, state string) int {
	t.Helper()

	var count int
	err := pool.QueryRow(t.Context(),
		"SELECT count(*) FROM jobqueue.jobs WHERE state = $1", state).Scan(&count)
	if err != nil {
		t.Fatalf("count %s jobs: %v", state, err)
	}
	return count
}

func TestWorker_RunsCommittedJob(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	client := NewClient(pool)

	received := make(chan testArgs, 1)
	w := newTestWorker(t, pool, 1, slog.DiscardHandler)
	Handle(w, func(_ context.Context, job Job[testArgs]) error {
		received <- job.Args
		return nil
	})
	startWorker(t, w)

	tx := beginTx(t, pool)
	result, err := client.EnqueueTx(ctx, tx, testArgs{UserID: 42}, Options{})
	if err != nil {
		t.Fatalf("EnqueueTx: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	testdb.WaitFor(t, testTimeout, "job to succeed", func() bool {
		return testdb.GetJob(t, pool, result.ID).State == "succeeded"
	})
	if got := <-received; got.UserID != 42 {
		t.Errorf("handler got user %d, want 42", got.UserID)
	}
}

func TestWorker_Concurrency(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)

	const limit, total = 3, 12
	for range total {
		testdb.InsertJob(t, pool, testdb.Job{})
	}

	var running, highest atomic.Int32
	release := make(chan struct{})
	w := newTestWorker(t, pool, limit, slog.DiscardHandler)
	Handle(w, func(ctx context.Context, _ Job[testArgs]) error {
		now := running.Add(1)
		defer running.Add(-1)
		for {
			old := highest.Load()
			if now <= old || highest.CompareAndSwap(old, now) {
				break
			}
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	startWorker(t, w)

	testdb.WaitFor(t, testTimeout, "all slots to be used", func() bool {
		return running.Load() == limit
	})
	// Give a broken worker several polls to claim too many jobs.
	time.Sleep(100 * time.Millisecond)
	if got := countJobsInState(t, pool, "running"); got != limit {
		t.Errorf("got %d claimed jobs, want %d", got, limit)
	}

	close(release)
	testdb.WaitFor(t, testTimeout, "all jobs to succeed", func() bool {
		return countJobsInState(t, pool, "succeeded") == total
	})
	if got := highest.Load(); got != limit {
		t.Errorf("got at most %d handlers at once, want %d", got, limit)
	}
}

func TestWorker_HandlerError(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	id := testdb.InsertJob(t, pool, testdb.Job{})

	w := newTestWorker(t, pool, 1, slog.DiscardHandler)
	Handle(w, func(context.Context, Job[testArgs]) error {
		return errors.New("mail server is down")
	})
	startWorker(t, w)

	var job testdb.Job
	testdb.WaitFor(t, testTimeout, "attempt to fail", func() bool {
		job = testdb.GetJob(t, pool, id)
		return job.LastError != nil
	})
	requireReleased(t, job, "available")
	if want := "mail server is down"; *job.LastError != want {
		t.Errorf("got error text %q, want %q", *job.LastError, want)
	}
}

func TestWorker_UnknownKind(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	id := testdb.InsertJob(t, pool, testdb.Job{Kind: "mystery", MaxAttempts: 1})
	startWorker(t, newTestWorker(t, pool, 1, slog.DiscardHandler))

	var job testdb.Job
	testdb.WaitFor(t, testTimeout, "job to become dead", func() bool {
		job = testdb.GetJob(t, pool, id)
		return job.State == "dead"
	})
	if job.LastError == nil || !strings.Contains(*job.LastError, `"mystery"`) {
		t.Error("the saved error does not name the unknown kind")
	}
}

func TestWorker_SavesResultWhileStopping(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	id := testdb.InsertJob(t, pool, testdb.Job{})

	started := make(chan struct{})
	w := newTestWorker(t, pool, 1, slog.DiscardHandler)
	Handle(w, func(ctx context.Context, _ Job[testArgs]) error {
		close(started)
		<-ctx.Done()
		return nil
	})
	stop := startWorker(t, w)

	select {
	case <-started:
	case <-time.After(testTimeout):
		t.Fatal("the job did not start")
	}
	stop()
	requireReleased(t, testdb.GetJob(t, pool, id), "succeeded")
}

// writerFunc lets a function receive log lines.
type writerFunc func(line []byte) (int, error)

func (f writerFunc) Write(line []byte) (int, error) { return f(line) }

// countLogs returns a log handler, and a counter of the lines that contain
// message.
func countLogs(message string) (slog.Handler, *atomic.Int32) {
	var count atomic.Int32
	handler := slog.NewTextHandler(writerFunc(func(line []byte) (int, error) {
		if strings.Contains(string(line), message) {
			count.Add(1)
		}
		return len(line), nil
	}), nil)
	return handler, &count
}

func TestWorker_SurvivesDatabaseError(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)

	if _, err := pool.Exec(ctx, "ALTER TABLE jobqueue.jobs RENAME TO jobs_hidden"); err != nil {
		t.Fatalf("hide jobs table: %v", err)
	}

	logs, failures := countLogs("could not claim jobs")
	w := newTestWorker(t, pool, 1, logs)
	Handle(w, func(context.Context, Job[testArgs]) error { return nil })
	startWorker(t, w)

	// Two failures prove that the worker tried again after the first.
	testdb.WaitFor(t, testTimeout, "two failed claims", func() bool {
		return failures.Load() >= 2
	})

	if _, err := pool.Exec(ctx, "ALTER TABLE jobqueue.jobs_hidden RENAME TO jobs"); err != nil {
		t.Fatalf("restore jobs table: %v", err)
	}
	id := testdb.InsertJob(t, pool, testdb.Job{})
	testdb.WaitFor(t, testTimeout, "job to succeed", func() bool {
		return testdb.GetJob(t, pool, id).State == "succeeded"
	})
}

func TestWorker_StopLeavesNoRunningJobs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)

	_, err := pool.Exec(ctx, `
		INSERT INTO jobqueue.jobs (kind, payload)
		SELECT 'test', '{}' FROM generate_series(1, 20000)`)
	if err != nil {
		t.Fatalf("insert jobs: %v", err)
	}

	w := newTestWorker(t, pool, 5, slog.DiscardHandler)
	Handle(w, func(context.Context, Job[testArgs]) error { return nil })

	// Random delays make some stops happen in the middle of a claim.
	for range 50 {
		delay := time.Duration(rand.IntN(15_000)) * time.Microsecond
		runCtx, cancel := context.WithTimeout(ctx, delay)
		err := w.Run(runCtx)
		cancel()
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	}

	if got := countJobsInState(t, pool, "running"); got != 0 {
		t.Errorf("got %d running jobs after the worker stopped, want 0", got)
	}
}

func TestWorker_NewIDForEachRun(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)

	workerIDs := make(chan string, 1)
	w := newTestWorker(t, pool, 1, slog.DiscardHandler)
	Handle(w, func(ctx context.Context, job Job[testArgs]) error {
		var id string
		err := pool.QueryRow(ctx,
			"SELECT locked_by FROM jobqueue.jobs WHERE id = $1", job.ID).Scan(&id)
		if err != nil {
			return err
		}
		workerIDs <- id
		return nil
	})

	runOnce := func() string {
		t.Helper()
		testdb.InsertJob(t, pool, testdb.Job{})
		stop := startWorker(t, w)
		defer stop()

		select {
		case id := <-workerIDs:
			return id
		case <-time.After(testTimeout):
			t.Fatal("the job did not run")
			return ""
		}
	}

	if first, second := runOnce(), runOnce(); first == second {
		t.Errorf("both runs used worker ID %q", first)
	}
}

func TestWorker_LostLease(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	job := insertAndClaim(t, pool, testdb.Job{})
	before := testdb.GetJob(t, pool, job.ID)

	logs, warnings := countLogs("lease was lost")
	w := newTestWorker(t, pool, 1, logs)
	Handle(w, func(context.Context, Job[testArgs]) error { return nil })

	// worker-1 owns the job, so the result from worker-2 must be dropped.
	w.runJob(t.Context(), "worker-2", job)

	if after := testdb.GetJob(t, pool, job.ID); !reflect.DeepEqual(after, before) {
		t.Errorf("the job changed from %+v to %+v", before, after)
	}
	if got := warnings.Load(); got != 1 {
		t.Errorf("got %d lost lease warnings, want 1", got)
	}
}

func TestWorker_RetriesUntilSuccess(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	id := testdb.InsertJob(t, pool, testdb.Job{})

	// Larger than needed, so extra runs are counted instead of blocking.
	starts := make(chan time.Time, 10)
	w := newTestWorker(t, pool, 1, slog.DiscardHandler)
	Handle(w, func(_ context.Context, job Job[testArgs]) error {
		starts <- time.Now()
		if job.Attempt < 3 {
			return errors.New("mail server is down")
		}
		return nil
	})
	startWorker(t, w)

	var job testdb.Job
	testdb.WaitFor(t, testTimeout, "job to succeed", func() bool {
		job = testdb.GetJob(t, pool, id)
		return job.State == "succeeded"
	})
	if job.Attempt != 3 {
		t.Errorf("got attempt %d, want 3", job.Attempt)
	}
	if got := len(starts); got != 3 {
		t.Fatalf("the handler ran %d times, want 3", got)
	}

	// Only check the shortest waits, because a slow machine can add any delay.
	first, second, third := <-starts, <-starts, <-starts
	if got, want := second.Sub(first), 800*time.Millisecond; got < want {
		t.Errorf("first retry came after %v, want at least %v", got, want)
	}
	if got, want := third.Sub(second), 1600*time.Millisecond; got < want {
		t.Errorf("second retry came after %v, want at least %v", got, want)
	}
}
