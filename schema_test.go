package commitq

import (
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hiteshsankhat/commitq/internal/testdb"
)

// PostgreSQL error codes.
const (
	uniqueViolation = "23505"
	checkViolation  = "23514"
)

// requireViolation checks that err is a PostgreSQL error with the given code,
// raised by the given constraint or unique index.
func requireViolation(t *testing.T, err error, code, constraint string) {
	t.Helper()

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("got error %v, want a violation of %s", err, constraint)
	}
	if pgErr.Code != code || pgErr.ConstraintName != constraint {
		t.Fatalf("got code %s from %q, want code %s from %q",
			pgErr.Code, pgErr.ConstraintName, code, constraint)
	}
}

func TestSchema_RejectsInvalidJobs(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)

	// Each case breaks exactly one rule.
	tests := []struct {
		name       string
		sql        string
		constraint string
	}{
		{
			name:       "unknown state",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload, state) VALUES ('test', '{}', 'paused')`,
			constraint: "jobs_state_check",
		},
		{
			name:       "zero max attempts",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload, max_attempts) VALUES ('test', '{}', 0)`,
			constraint: "jobs_max_attempts_check",
		},
		{
			name:       "negative attempt",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload, attempt) VALUES ('test', '{}', -1)`,
			constraint: "jobs_attempt_check",
		},
		{
			name:       "attempt above max attempts",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload, attempt, max_attempts) VALUES ('test', '{}', 4, 3)`,
			constraint: "jobs_attempt_check",
		},
		{
			name: "running without a worker",
			sql: `INSERT INTO jobqueue.jobs (kind, payload, state, attempt, lease_until)
				VALUES ('test', '{}', 'running', 1, now())`,
			constraint: "jobs_locked_by_check",
		},
		{
			name:       "available with a worker",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload, locked_by) VALUES ('test', '{}', 'worker-1')`,
			constraint: "jobs_locked_by_check",
		},
		{
			name: "running without a lease",
			sql: `INSERT INTO jobqueue.jobs (kind, payload, state, attempt, locked_by)
				VALUES ('test', '{}', 'running', 1, 'worker-1')`,
			constraint: "jobs_lease_until_check",
		},
		{
			name:       "available with a lease",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload, lease_until) VALUES ('test', '{}', now())`,
			constraint: "jobs_lease_until_check",
		},
		{
			name:       "succeeded without a finish time",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload, state, attempt) VALUES ('test', '{}', 'succeeded', 1)`,
			constraint: "jobs_finished_at_check",
		},
		{
			name:       "available with a finish time",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload, finished_at) VALUES ('test', '{}', now())`,
			constraint: "jobs_finished_at_check",
		},
		{
			name:       "empty kind",
			sql:        `INSERT INTO jobqueue.jobs (kind, payload) VALUES ('', '{}')`,
			constraint: "jobs_kind_check",
		},
		{
			name:       "empty queue",
			sql:        `INSERT INTO jobqueue.jobs (queue, kind, payload) VALUES ('', 'test', '{}')`,
			constraint: "jobs_queue_check",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := pool.Exec(t.Context(), tt.sql)
			requireViolation(t, err, checkViolation, tt.constraint)
		})
	}
}

func TestSchema_AcceptsValidJobs(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)

	worker := "worker-1"
	now := time.Now()
	leaseUntil := now.Add(time.Minute)

	tests := []struct {
		name string
		job  testdb.Job
	}{
		{"available", testdb.Job{State: "available"}},
		{"running", testdb.Job{State: "running", Attempt: 1, LockedBy: &worker, LeaseUntil: &leaseUntil}},
		{"succeeded", testdb.Job{State: "succeeded", Attempt: 1, FinishedAt: &now}},
		{"dead", testdb.Job{State: "dead", Attempt: 3, MaxAttempts: 3, FinishedAt: &now}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := testdb.InsertJob(t, pool, tt.job)
			got := testdb.GetJob(t, pool, id)
			if got.State != tt.job.State {
				t.Errorf("got state %q, want %q", got.State, tt.job.State)
			}
			if got.Attempt != tt.job.Attempt {
				t.Errorf("got attempt %d, want %d", got.Attempt, tt.job.Attempt)
			}
		})
	}
}

func TestSchema_UniqueKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)

	key := "welcome:1"
	firstID := testdb.InsertJob(t, pool, testdb.Job{UniqueKey: &key})

	requireDuplicateRejected := func() {
		t.Helper()
		// Same queue and kind as the defaults in InsertJob.
		_, err := pool.Exec(ctx,
			"INSERT INTO jobqueue.jobs (queue, kind, payload, unique_key) VALUES ('default', 'test', '{}', $1)", key)
		requireViolation(t, err, uniqueViolation, "jobs_unique_idx")
	}

	// The first job is available.
	requireDuplicateRejected()

	_, err := pool.Exec(ctx, `
		UPDATE jobqueue.jobs
		SET state = 'running', attempt = 1, locked_by = 'worker-1',
		    lease_until = now() + interval '1 minute'
		WHERE id = $1`, firstID)
	if err != nil {
		t.Fatalf("start first job: %v", err)
	}
	requireDuplicateRejected()

	_, err = pool.Exec(ctx, `
		UPDATE jobqueue.jobs
		SET state = 'succeeded', finished_at = now(),
		    locked_by = NULL, lease_until = NULL
		WHERE id = $1`, firstID)
	if err != nil {
		t.Fatalf("finish first job: %v", err)
	}

	// InsertJob fails the test if the key is still blocked.
	testdb.InsertJob(t, pool, testdb.Job{UniqueKey: &key})
}

func TestDatabases_AreIsolated(t *testing.T) {
	t.Parallel()
	first := testdb.NewMigrated(t, Migrate)
	second := testdb.NewMigrated(t, Migrate)

	testdb.InsertJob(t, first, testdb.Job{})

	var jobs int
	if err := second.QueryRow(t.Context(), "SELECT count(*) FROM jobqueue.jobs").Scan(&jobs); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if jobs != 0 {
		t.Errorf("got %d jobs in the second database, want 0", jobs)
	}
}
