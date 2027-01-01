package commitq

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// rowQuerier is implemented by both *pgxpool.Pool and pgx.Tx, so the same
// query can run with or without the caller's transaction.
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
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
