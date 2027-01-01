package commitq

import (
	"context"
	"testing"
	"time"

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
