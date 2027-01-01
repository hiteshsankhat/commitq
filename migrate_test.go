package commitq

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hiteshsankhat/commitq/internal/testdb"
)

func tableExists(t *testing.T, pool *pgxpool.Pool, name string) bool {
	t.Helper()

	var exists bool
	err := pool.QueryRow(t.Context(), "SELECT to_regclass($1::text) IS NOT NULL", name).Scan(&exists)
	if err != nil {
		t.Fatalf("check table %s: %v", name, err)
	}
	return exists
}

// requireVersionOne checks that only migration 1 is recorded.
func requireVersionOne(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	var count, version int
	err := pool.QueryRow(t.Context(),
		"SELECT count(*), coalesce(max(version), 0) FROM jobqueue.schema_version",
	).Scan(&count, &version)
	if err != nil {
		t.Fatalf("read schema version: %v", err)
	}
	if count != 1 || version != 1 {
		t.Fatalf("got %d version rows with highest version %d, want 1 row with version 1", count, version)
	}
}

func TestMigrate_FirstRun(t *testing.T) {
	t.Parallel()
	pool := testdb.NewMigrated(t, Migrate)

	if err := Migrate(t.Context(), pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if !tableExists(t, pool, "jobqueue.jobs") {
		t.Error("jobqueue.jobs does not exist")
	}
	requireVersionOne(t, pool)
}

func TestMigrate_SecondRun(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)
	readAppliedAt := func() time.Time {
		t.Helper()
		var appliedAt time.Time
		err := pool.QueryRow(ctx,
			"SELECT applied_at FROM jobqueue.schema_version WHERE version = 1",
		).Scan(&appliedAt)
		if err != nil {
			t.Fatalf("read applied_at: %v", err)
		}
		return appliedAt
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("first Migrate: %v", err)
	}

	before := readAppliedAt()
	if _, err := pool.Exec(ctx, "INSERT INTO jobqueue.jobs (kind, payload) VALUES ('test', '{}')"); err != nil {
		t.Fatalf("insert job: %v", err)
	}

	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	requireVersionOne(t, pool)
	if after := readAppliedAt(); !after.Equal(before) {
		t.Errorf("applied_at changed from %v to %v", before, after)
	}

	var jobs int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM jobqueue.jobs").Scan(&jobs); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if jobs != 1 {
		t.Errorf("got %d jobs, want 1", jobs)
	}
}

func TestMigrate_Concurrent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)

	const callers = 8
	start := make(chan struct{})
	var wg sync.WaitGroup

	for range callers {
		wg.Go(func() {
			<-start
			if err := Migrate(ctx, pool); err != nil {
				t.Errorf("Migrate: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()
	requireVersionOne(t, pool)
}

func TestApplyMigration_RollsBackOnError(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := testdb.NewMigrated(t, Migrate)

	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	bad := migration{
		version: 2,
		name:    "0002_bad.sql",
		sql:     "CREATE TABLE jobqueue.leftover (id int); SELECT missing_column;",
	}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return applyMigration(ctx, tx, bad)
	})
	// 42703 means the column doesn't exist, so the migration failed after
	// creating the table.
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42703" {
		t.Fatalf("got error %v, want PostgreSQL error 42703", err)
	}

	if tableExists(t, pool, "jobqueue.leftover") {
		t.Error("the failed migration left a table behind")
	}
	requireVersionOne(t, pool)
}

func TestLoadMigrations(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		files   fstest.MapFS
		want    []migration
		wantErr bool
	}{
		{
			name: "valid files in order",
			files: fstest.MapFS{
				"migrations/0002_second.sql": {Data: []byte("SELECT 2;")},
				"migrations/0001_first.sql":  {Data: []byte("SELECT 1;")},
			},
			want: []migration{
				{version: 1, name: "0001_first.sql", sql: "SELECT 1;"},
				{version: 2, name: "0002_second.sql", sql: "SELECT 2;"},
			},
		},
		{
			name:    "no number",
			files:   fstest.MapFS{"migrations/init.sql": {}},
			wantErr: true,
		},
		{
			name: "gap in numbers",
			files: fstest.MapFS{
				"migrations/0001_first.sql": {},
				"migrations/0003_third.sql": {},
			},
			wantErr: true,
		},
		{
			name: "repeated number",
			files: fstest.MapFS{
				"migrations/0001_a.sql": {},
				"migrations/0001_b.sql": {},
			},
			wantErr: true,
		},
		{
			name:    "missing folder",
			files:   fstest.MapFS{},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := loadMigrations(tt.files)
			if (err != nil) != tt.wantErr {
				t.Fatalf("got error %v, want error: %t", err, tt.wantErr)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}
