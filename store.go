package commitq

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// retryDelay is how long a failed job waits before its next attempt.
const retryDelay = time.Second

// maxErrorLength is the most error text saved for a job, in bytes.
const maxErrorLength = 4000

// rowQuerier, multiRowQuerier and execer are implemented by both *pgxpool.Pool
// and pgx.Tx, so the same query can run with or without a transaction.
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type multiRowQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// The conflict rule must match jobs_unique_idx.
const insertJobSQL = `
INSERT INTO jobqueue.jobs (
    queue, kind, payload, priority, max_attempts, run_at, unique_key
)
VALUES ($1, $2, $3, $4, $5, coalesce($6::timestamptz, now()), $7)
ON CONFLICT (queue, kind, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('available', 'running')
    DO NOTHING
RETURNING id`

// insertJob saves one job, or reports a duplicate if an identical job is
// already waiting or running.
func insertJob(ctx context.Context, db rowQuerier, params insertParams) (EnqueueResult, error) {
	var id int64
	err := db.QueryRow(ctx, insertJobSQL,
		params.queue,
		params.kind,
		params.payload,
		params.priority,
		params.maxAttempts,
		params.runAt,
		params.uniqueKey,
	).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return EnqueueResult{Duplicate: true}, nil
	}
	if err != nil {
		return EnqueueResult{}, err
	}
	return EnqueueResult{ID: id}, nil
}

// claimedJob is a job this worker has just claimed. Its fields are exported
// because pgx can only fill in exported fields.
type claimedJob struct {
	ID          int64           `db:"id"`
	Kind        string          `db:"kind"`
	Payload     json.RawMessage `db:"payload"`
	Attempt     int             `db:"attempt"`
	MaxAttempts int             `db:"max_attempts"`
}

// This is the only query that increases attempt. SKIP LOCKED makes workers
// pass over jobs that another worker is claiming, instead of waiting for them.
const claimJobsSQL = `
WITH next AS (
    SELECT id
    FROM jobqueue.jobs
    WHERE queue = $1 AND state = 'available' AND run_at <= now()
    ORDER BY priority DESC, run_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE jobqueue.jobs j
SET state = 'running',
    attempt = j.attempt + 1,
    locked_by = $3,
    lease_until = now() + $4::interval
FROM next
WHERE j.id = next.id
RETURNING j.id, j.kind, j.payload, j.attempt, j.max_attempts`

// claimJobs marks up to limit ready jobs in queue as running for workerID, and
// returns them. It returns no jobs if none are ready.
//
// The best jobs are claimed first, but the order of the returned jobs is not
// guaranteed.
func claimJobs(
	ctx context.Context,
	db multiRowQuerier,
	queue string,
	limit int,
	workerID string,
	lease time.Duration,
) ([]claimedJob, error) {
	rows, err := db.Query(ctx, claimJobsSQL, queue, limit, workerID, lease)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[claimedJob])
}

// The worker ID and attempt identify one run of a job, so a worker that lost
// its lease can't change a later run.
const completeJobSQL = `
UPDATE jobqueue.jobs
SET state = 'succeeded',
    finished_at = now(),
    locked_by = NULL,
    lease_until = NULL
WHERE id = $1 AND state = 'running' AND locked_by = $2 AND attempt = $3`

// completeJob marks a job as succeeded. It returns false, and changes nothing,
// if workerID no longer owns this attempt.
func completeJob(ctx context.Context, db execer, workerID string, job claimedJob) (bool, error) {
	tag, err := db.Exec(ctx, completeJobSQL, job.ID, workerID, job.Attempt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

const failJobSQL = `
UPDATE jobqueue.jobs
SET state       = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'available' END,
    run_at      = CASE WHEN attempt >= max_attempts THEN run_at ELSE now() + $5::interval END,
    finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
    last_error  = $4,
    locked_by   = NULL,
    lease_until = NULL
WHERE id = $1 AND state = 'running' AND locked_by = $2 AND attempt = $3`

// failJob records a failed attempt. The job becomes available again after
// delay, or dead if it has no attempts left. It returns false, and changes
// nothing, if workerID no longer owns this attempt.
func failJob(
	ctx context.Context,
	db execer,
	workerID string,
	job claimedJob,
	errorText string,
	delay time.Duration,
) (bool, error) {
	tag, err := db.Exec(ctx, failJobSQL,
		job.ID, workerID, job.Attempt, cleanErrorText(errorText), delay)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// cleanErrorText shortens text and removes bytes that PostgreSQL can't store.
// Otherwise, the failure could not be saved and the job would stay running
// until its lease expired.
func cleanErrorText(text string) string {
	if len(text) > maxErrorLength {
		text = text[:maxErrorLength]
	}
	// This also removes a character that was cut in half above.
	text = strings.ToValidUTF8(text, "")
	return strings.ReplaceAll(text, "\x00", "")
}
