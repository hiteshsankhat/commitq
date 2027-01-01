package commitq

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// rowQuerier and multiRowQuerier are implemented by both *pgxpool.Pool and
// pgx.Tx, so the same query can run with or without a transaction.
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type multiRowQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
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
