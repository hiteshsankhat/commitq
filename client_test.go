package commitq

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hiteshsankhat/commitq/internal/testdb"
)

// beginTx starts a transaction and rolls it back after the test, unless the
// test has already finished it.
func beginTx(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()

	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	t.Cleanup(func() {
		// t.Context() is already cancelled when cleanup runs. Rolling back a
		// finished transaction returns an error that doesn't matter here.
		_ = tx.Rollback(context.Background())
	})
	return tx
}

func countJobs(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()

	var count int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM jobqueue.jobs").Scan(&count); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	return count
}

func TestEnqueueTx_Commit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	client := NewClient(pool)
	tx := beginTx(t, pool)

	result, err := client.EnqueueTx(ctx, tx, testArgs{UserID: 42}, Options{})
	if err != nil {
		t.Fatalf("EnqueueTx: %v", err)
	}
	if result.Duplicate {
		t.Error("got a duplicate, want a new job")
	}
	// The pool uses another connection, so it can't see uncommitted jobs.
	if got := countJobs(t, pool); got != 0 {
		t.Fatalf("got %d jobs before commit, want 0", got)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := countJobs(t, pool); got != 1 {
		t.Errorf("got %d jobs after commit, want 1", got)
	}
	// GetJob fails the test if the returned ID is wrong.
	testdb.GetJob(t, pool, result.ID)
}

func TestEnqueueTx_Rollback(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	client := NewClient(pool)

	if _, err := pool.Exec(ctx, "CREATE TABLE users (id bigint PRIMARY KEY)"); err != nil {
		t.Fatalf("create users table: %v", err)
	}

	tx := beginTx(t, pool)
	if _, err := tx.Exec(ctx, "INSERT INTO users (id) VALUES (42)"); err != nil {
		t.Fatalf("insert user: %v", err)
	}
	if _, err := client.EnqueueTx(ctx, tx, testArgs{UserID: 42}, Options{}); err != nil {
		t.Fatalf("EnqueueTx: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("roll back: %v", err)
	}

	var users int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM users").Scan(&users); err != nil {
		t.Fatalf("count users: %v", err)
	}
	if users != 0 {
		t.Errorf("got %d users after rollback, want 0", users)
	}
	if got := countJobs(t, pool); got != 0 {
		t.Errorf("got %d jobs after rollback, want 0", got)
	}
}

func TestEnqueueTx_InvalidInput(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	client := NewClient(pool)
	tx := beginTx(t, pool)

	if _, err := client.EnqueueTx(ctx, tx, kindArgs(""), Options{}); err == nil {
		t.Fatal("got no error for an empty kind")
	}

	// The same transaction must still work.
	if _, err := client.EnqueueTx(ctx, tx, testArgs{UserID: 42}, Options{}); err != nil {
		t.Fatalf("EnqueueTx after invalid input: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := countJobs(t, pool); got != 1 {
		t.Errorf("got %d jobs, want 1", got)
	}
}

func TestEnqueue_Defaults(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	client := NewClient(pool)

	result, err := client.Enqueue(t.Context(), testArgs{UserID: 42}, Options{})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	got := testdb.GetJob(t, pool, result.ID)
	if got.Queue != "default" {
		t.Errorf("got queue %q, want %q", got.Queue, "default")
	}
	if got.Kind != "test" {
		t.Errorf("got kind %q, want %q", got.Kind, "test")
	}
	if got.State != "available" {
		t.Errorf("got state %q, want %q", got.State, "available")
	}
	if got.Priority != 0 {
		t.Errorf("got priority %d, want 0", got.Priority)
	}
	if got.Attempt != 0 {
		t.Errorf("got attempt %d, want 0", got.Attempt)
	}
	if got.MaxAttempts != 10 {
		t.Errorf("got max attempts %d, want 10", got.MaxAttempts)
	}
	if got.UniqueKey != nil {
		t.Errorf("got unique key %q, want none", *got.UniqueKey)
	}
	// Both come from now() in the same statement.
	if !got.RunAt.Equal(got.CreatedAt) {
		t.Errorf("got run time %v, want the creation time %v", got.RunAt, got.CreatedAt)
	}
}

func TestEnqueue_Options(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)
	client := NewClient(pool)

	args := testArgs{UserID: 42}
	opts := Options{
		Queue:    "email",
		Priority: 7,
		// PostgreSQL stores microseconds.
		RunAt:       time.Now().Add(time.Hour).Truncate(time.Microsecond),
		MaxAttempts: 3,
		UniqueKey:   "welcome:42",
	}
	result, err := client.Enqueue(t.Context(), args, opts)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	got := testdb.GetJob(t, pool, result.ID)
	if got.Queue != opts.Queue {
		t.Errorf("got queue %q, want %q", got.Queue, opts.Queue)
	}
	if got.Priority != opts.Priority {
		t.Errorf("got priority %d, want %d", got.Priority, opts.Priority)
	}
	if !got.RunAt.Equal(opts.RunAt) {
		t.Errorf("got run time %v, want %v", got.RunAt, opts.RunAt)
	}
	if got.MaxAttempts != opts.MaxAttempts {
		t.Errorf("got max attempts %d, want %d", got.MaxAttempts, opts.MaxAttempts)
	}
	if got.UniqueKey == nil {
		t.Errorf("got no unique key, want %q", opts.UniqueKey)
	} else if *got.UniqueKey != opts.UniqueKey {
		t.Errorf("got unique key %q, want %q", *got.UniqueKey, opts.UniqueKey)
	}

	// Compare decoded values, because jsonb changes the spacing.
	var gotArgs testArgs
	if err := json.Unmarshal(got.Payload, &gotArgs); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if gotArgs != args {
		t.Errorf("got args %+v, want %+v", gotArgs, args)
	}
}

func TestEnqueue_Duplicate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	client := NewClient(pool)
	opts := Options{UniqueKey: "welcome:42"}

	first, err := client.Enqueue(ctx, testArgs{UserID: 42}, opts)
	if err != nil {
		t.Fatalf("first Enqueue: %v", err)
	}
	if first.Duplicate || first.ID == 0 {
		t.Errorf("got first result %+v, want a new job", first)
	}

	second, err := client.Enqueue(ctx, testArgs{UserID: 42}, opts)
	if err != nil {
		t.Fatalf("second Enqueue: %v", err)
	}
	if want := (EnqueueResult{Duplicate: true}); second != want {
		t.Errorf("got second result %+v, want %+v", second, want)
	}
	if got := countJobs(t, pool); got != 1 {
		t.Errorf("got %d jobs, want 1", got)
	}
}
