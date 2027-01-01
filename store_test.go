package commitq

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hiteshsankhat/commitq/internal/testdb"
)

const testLease = time.Minute

// requireClaimed claims up to limit jobs from the default queue and checks
// that exactly the wanted jobs were claimed, in any order.
func requireClaimed(t *testing.T, ctx context.Context, db multiRowQuerier, limit int, want ...int64) {
	t.Helper()

	jobs, err := claimJobs(ctx, db, "default", limit, "worker-1", testLease)
	if err != nil {
		t.Fatalf("claimJobs: %v", err)
	}
	got := make(map[int64]bool, len(jobs))
	for _, job := range jobs {
		got[job.ID] = true
	}
	if len(jobs) != len(want) {
		t.Fatalf("claimed jobs %v, want %v", got, want)
	}
	for _, id := range want {
		if !got[id] {
			t.Fatalf("claimed jobs %v, want %v", got, want)
		}
	}
}

func TestClaimJobs_MarksRunning(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	id := testdb.InsertJob(t, pool, testdb.Job{Kind: "send_email", MaxAttempts: 3})

	jobs, err := claimJobs(ctx, pool, "default", 1, "worker-1", testLease)
	if err != nil {
		t.Fatalf("claimJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("claimed %d jobs, want 1", len(jobs))
	}
	job := jobs[0]
	if job.ID != id || job.Kind != "send_email" || string(job.Payload) != "{}" ||
		job.Attempt != 1 || job.MaxAttempts != 3 {
		t.Errorf("got claimed job %+v with payload %s", job, job.Payload)
	}

	saved := testdb.GetJob(t, pool, id)
	if saved.State != "running" {
		t.Errorf("got state %q, want %q", saved.State, "running")
	}
	if saved.Attempt != 1 {
		t.Errorf("got attempt %d, want 1", saved.Attempt)
	}
	if saved.LockedBy == nil {
		t.Error("got no worker, want worker-1")
	} else if *saved.LockedBy != "worker-1" {
		t.Errorf("got worker %q, want worker-1", *saved.LockedBy)
	}

	// Use the database clock, because it also set the lease.
	var leaseOK bool
	err = pool.QueryRow(ctx, `
		SELECT lease_until > now() + interval '50 seconds'
		   AND lease_until <= now() + interval '60 seconds'
		FROM jobqueue.jobs
		WHERE id = $1`, id).Scan(&leaseOK)
	if err != nil {
		t.Fatalf("check lease: %v", err)
	}
	if !leaseOK {
		t.Errorf("got lease until %v, want about one minute from now", saved.LeaseUntil)
	}
}

func TestClaimJobs_SkipsLocked(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	first := testdb.InsertJob(t, pool, testdb.Job{})
	second := testdb.InsertJob(t, pool, testdb.Job{})

	// Both transactions stay open until the test ends.
	tx1 := beginTx(t, pool)
	tx2 := beginTx(t, pool)
	requireClaimed(t, t.Context(), tx1, 1, first)

	// Without SKIP LOCKED, this would wait for tx1 until the timeout.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	requireClaimed(t, ctx, tx2, 10, second)
}

func TestClaimJobs_Order(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	now := time.Now()

	// Insert in the opposite order, so IDs can't give the right answer.
	low := testdb.InsertJob(t, pool, testdb.Job{Priority: 0, RunAt: now.Add(-3 * time.Hour)})
	highLater := testdb.InsertJob(t, pool, testdb.Job{Priority: 5, RunAt: now.Add(-1 * time.Hour)})
	highEarlier := testdb.InsertJob(t, pool, testdb.Job{Priority: 5, RunAt: now.Add(-2 * time.Hour)})

	// Claim one at a time, because the order within a batch isn't guaranteed.
	requireClaimed(t, ctx, pool, 1, highEarlier)
	requireClaimed(t, ctx, pool, 1, highLater)
	requireClaimed(t, ctx, pool, 1, low)
}

func TestClaimJobs_OnlyGivenQueue(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	other := testdb.InsertJob(t, pool, testdb.Job{Queue: "email", Priority: 9})
	wanted := testdb.InsertJob(t, pool, testdb.Job{})

	requireClaimed(t, t.Context(), pool, 10, wanted)
	if got := testdb.GetJob(t, pool, other); got.State != "available" {
		t.Errorf("got state %q for the other queue's job, want %q", got.State, "available")
	}
}

func TestClaimJobs_FutureJob(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	testdb.InsertJob(t, pool, testdb.Job{RunAt: time.Now().Add(time.Hour)})

	requireClaimed(t, t.Context(), pool, 10)
}

func TestClaimJobs_Limit(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	first := testdb.InsertJob(t, pool, testdb.Job{})
	second := testdb.InsertJob(t, pool, testdb.Job{})
	testdb.InsertJob(t, pool, testdb.Job{})

	requireClaimed(t, t.Context(), pool, 2, first, second)
}

// insertAndClaim saves a job in the default queue and claims it as worker-1.
func insertAndClaim(t *testing.T, pool *pgxpool.Pool, job testdb.Job) claimedJob {
	t.Helper()

	testdb.InsertJob(t, pool, job)
	jobs, err := claimJobs(t.Context(), pool, "default", 1, "worker-1", testLease)
	if err != nil {
		t.Fatalf("claimJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("claimed %d jobs, want 1", len(jobs))
	}
	return jobs[0]
}

// requireReleased checks the job's state, and that no worker holds it.
func requireReleased(t *testing.T, job testdb.Job, wantState string) {
	t.Helper()

	if job.State != wantState {
		t.Fatalf("got state %q, want %q", job.State, wantState)
	}
	if job.LockedBy != nil {
		t.Errorf("got worker %q, want none", *job.LockedBy)
	}
	if job.LeaseUntil != nil {
		t.Errorf("got lease until %v, want none", job.LeaseUntil)
	}
}

func TestCompleteJob(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	job := insertAndClaim(t, pool, testdb.Job{})

	ok, err := completeJob(t.Context(), pool, "worker-1", job)
	if err != nil {
		t.Fatalf("completeJob: %v", err)
	}
	if !ok {
		t.Fatal("completeJob did not match the job")
	}

	saved := testdb.GetJob(t, pool, job.ID)
	requireReleased(t, saved, "succeeded")
	if saved.FinishedAt == nil {
		t.Error("got no finish time")
	}
	if saved.Attempt != 1 {
		t.Errorf("got attempt %d, want 1", saved.Attempt)
	}
}

func TestCompleteJob_Twice(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	job := insertAndClaim(t, pool, testdb.Job{})

	for i, want := range []bool{true, false} {
		ok, err := completeJob(t.Context(), pool, "worker-1", job)
		if err != nil {
			t.Fatalf("call %d: completeJob: %v", i+1, err)
		}
		if ok != want {
			t.Errorf("call %d: got %t, want %t", i+1, ok, want)
		}
	}
}

func TestFailJob_Retry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	job := insertAndClaim(t, pool, testdb.Job{MaxAttempts: 3})

	// PostgreSQL would reject the zero byte if it were not removed.
	ok, err := failJob(ctx, pool, "worker-1", job, "mail server\x00 is down", time.Minute)
	if err != nil {
		t.Fatalf("failJob: %v", err)
	}
	if !ok {
		t.Fatal("failJob did not match the job")
	}

	saved := testdb.GetJob(t, pool, job.ID)
	requireReleased(t, saved, "available")
	if saved.Attempt != 1 {
		t.Errorf("got attempt %d, want 1", saved.Attempt)
	}
	if saved.FinishedAt != nil {
		t.Errorf("got finish time %v, want none", saved.FinishedAt)
	}
	if saved.LastError == nil {
		t.Error("got no error text")
	} else if want := "mail server is down"; *saved.LastError != want {
		t.Errorf("got error text %q, want %q", *saved.LastError, want)
	}

	// Use the database clock, because it also set the run time.
	var delayOK bool
	err = pool.QueryRow(ctx, `
		SELECT run_at > now() + interval '50 seconds'
		   AND run_at <= now() + interval '60 seconds'
		FROM jobqueue.jobs
		WHERE id = $1`, job.ID).Scan(&delayOK)
	if err != nil {
		t.Fatalf("check run time: %v", err)
	}
	if !delayOK {
		t.Errorf("got run time %v, want about one minute from now", saved.RunAt)
	}
}

func TestFailJob_LastAttempt(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	job := insertAndClaim(t, pool, testdb.Job{MaxAttempts: 1})

	ok, err := failJob(t.Context(), pool, "worker-1", job, "mail server is down", retryDelay)
	if err != nil {
		t.Fatalf("failJob: %v", err)
	}
	if !ok {
		t.Fatal("failJob did not match the job")
	}

	saved := testdb.GetJob(t, pool, job.ID)
	requireReleased(t, saved, "dead")
	if saved.FinishedAt == nil {
		t.Error("got no finish time")
	}
	if saved.LastError == nil {
		t.Error("got no error text")
	} else if want := "mail server is down"; *saved.LastError != want {
		t.Errorf("got error text %q, want %q", *saved.LastError, want)
	}
}

func TestStaleWorker_ChangesNothing(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)

	// The job has run once before, so worker-1 now owns attempt 2.
	current := insertAndClaim(t, pool, testdb.Job{Attempt: 1})
	oldRun := current
	oldRun.Attempt = 1

	complete := func(ctx context.Context, workerID string, job claimedJob) (bool, error) {
		return completeJob(ctx, pool, workerID, job)
	}
	fail := func(ctx context.Context, workerID string, job claimedJob) (bool, error) {
		return failJob(ctx, pool, workerID, job, "too late", retryDelay)
	}

	tests := []struct {
		name     string
		update   func(ctx context.Context, workerID string, job claimedJob) (bool, error)
		workerID string
		job      claimedJob
	}{
		{"complete with the wrong worker", complete, "worker-2", current},
		{"complete with an old attempt", complete, "worker-1", oldRun},
		{"fail with the wrong worker", fail, "worker-2", current},
		{"fail with an old attempt", fail, "worker-1", oldRun},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := testdb.GetJob(t, pool, current.ID)

			ok, err := tt.update(t.Context(), tt.workerID, tt.job)
			if err != nil {
				t.Fatalf("update: %v", err)
			}
			if ok {
				t.Error("the stale update matched the job")
			}
			if after := testdb.GetJob(t, pool, current.ID); !reflect.DeepEqual(after, before) {
				t.Errorf("the job changed from %+v to %+v", before, after)
			}
		})
	}
}

func TestCleanErrorText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want string
	}{
		{"normal text", "mail server is down", "mail server is down"},
		{"zero byte", "a\x00b", "ab"},
		{"invalid UTF-8", "a\xffb", "ab"},
		{"long text", strings.Repeat("a", 5000), strings.Repeat("a", 4000)},
		// é is two bytes, so the limit falls in the middle of it.
		{"split character", strings.Repeat("a", 3999) + "é", strings.Repeat("a", 3999)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := cleanErrorText(tt.text); got != tt.want {
				t.Errorf("got %d bytes %.40q, want %d bytes %.40q", len(got), got, len(tt.want), tt.want)
			}
		})
	}
}
