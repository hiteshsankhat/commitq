package commitq

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Client enqueues jobs. Create one with NewClient and share it: it is safe for
// concurrent use.
type Client struct {
	pool *pgxpool.Pool
}

// NewClient returns a client that uses pool. The caller still owns the pool and
// must close it. Run Migrate before enqueueing jobs.
func NewClient(pool *pgxpool.Pool) *Client {
	return &Client{pool: pool}
}

// EnqueueResult describes the outcome of enqueueing a job.
type EnqueueResult struct {
	// ID is the new job's ID. It is 0 when Duplicate is true.
	ID int64

	// Duplicate is true when a job with the same queue, kind and unique key is
	// already waiting or running, so no new job was created.
	Duplicate bool
}

// EnqueueTx saves a job in the caller's transaction. The job exists only if the
// caller commits, and workers can't see it before then.
//
// EnqueueTx never commits or rolls back tx. Invalid options and arguments that
// can't be encoded as JSON are rejected before any SQL runs, so tx stays
// usable. After a database error, roll tx back.
func (c *Client) EnqueueTx(ctx context.Context, tx pgx.Tx, args JobArgs, opts Options) (EnqueueResult, error) {
	return enqueue(ctx, tx, args, opts)
}

// Enqueue saves a job immediately, without a transaction. To save a job
// together with other data, use EnqueueTx.
func (c *Client) Enqueue(ctx context.Context, args JobArgs, opts Options) (EnqueueResult, error) {
	return enqueue(ctx, c.pool, args, opts)
}

func enqueue(ctx context.Context, db rowQuerier, args JobArgs, opts Options) (EnqueueResult, error) {
	params, err := newInsertParams(args, opts)
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("commitq: enqueue: %w", err)
	}
	result, err := insertJob(ctx, db, params)
	if err != nil {
		return EnqueueResult{}, fmt.Errorf("commitq: enqueue: %w", err)
	}
	return result, nil
}
