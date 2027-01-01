package testdb

import (
	"cmp"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Job is one row of the jobqueue.jobs table. Pointer fields can be NULL.
type Job struct {
	ID          int64           `db:"id"`
	Queue       string          `db:"queue"`
	Kind        string          `db:"kind"`
	Payload     json.RawMessage `db:"payload"`
	State       string          `db:"state"`
	Priority    int16           `db:"priority"`
	Attempt     int             `db:"attempt"`
	MaxAttempts int             `db:"max_attempts"`
	RunAt       time.Time       `db:"run_at"`
	LockedBy    *string         `db:"locked_by"`
	LeaseUntil  *time.Time      `db:"lease_until"`
	UniqueKey   *string         `db:"unique_key"`
	LastError   *string         `db:"last_error"`
	CreatedAt   time.Time       `db:"created_at"`
	FinishedAt  *time.Time      `db:"finished_at"`
}

// InsertJob saves a job in any state and returns its ID.
//
// Empty Queue, Kind, Payload, State, MaxAttempts and RunAt fields get simple
// defaults. ID and CreatedAt are ignored, because the database sets them.
// Leases and finish times are never filled in, so tests must set them for
// states that need them.
func InsertJob(t *testing.T, pool *pgxpool.Pool, job Job) int64 {
	t.Helper()

	payload := job.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}

	// A nil run time makes the query use the database clock.
	var runAt *time.Time
	if !job.RunAt.IsZero() {
		runAt = &job.RunAt
	}

	var id int64
	err := pool.QueryRow(t.Context(), `
		INSERT INTO jobqueue.jobs (
			queue, kind, payload, state, priority, attempt, max_attempts,
			run_at, locked_by, lease_until, unique_key, last_error, finished_at
		)
		VALUES (
			$1, $2, $3, $4, $5, $6, $7,
			coalesce($8::timestamptz, now()), $9, $10, $11, $12, $13
		)
		RETURNING id`,
		cmp.Or(job.Queue, "default"),
		cmp.Or(job.Kind, "test"),
		payload,
		cmp.Or(job.State, "available"),
		job.Priority,
		job.Attempt,
		cmp.Or(job.MaxAttempts, 10),
		runAt,
		job.LockedBy,
		job.LeaseUntil,
		job.UniqueKey,
		job.LastError,
		job.FinishedAt,
	).Scan(&id)
	if err != nil {
		t.Fatalf("insert job: %v", err)
	}
	return id
}

// GetJob returns the job with the given ID.
func GetJob(t *testing.T, pool *pgxpool.Pool, id int64) Job {
	t.Helper()

	// Query errors are also returned by CollectExactlyOneRow.
	rows, _ := pool.Query(t.Context(), "SELECT * FROM jobqueue.jobs WHERE id = $1", id)
	job, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Job])
	if err != nil {
		t.Fatalf("get job %d: %v", id, err)
	}
	return job
}

// WaitFor waits until condition returns true, and fails the test if that takes
// longer than timeout. The description completes "timed out waiting for".
func WaitFor(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for !condition() {
		select {
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", description)
		case <-ticker.C:
		}
	}
}
