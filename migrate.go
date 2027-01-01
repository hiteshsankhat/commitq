package commitq

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// migrationLockID is the PostgreSQL advisory lock held while migrating.
// Every process must use the same number, so never change it.
const migrationLockID int64 = 7_205_881_346

const createVersionTableSQL = `
CREATE SCHEMA IF NOT EXISTS jobqueue;

CREATE TABLE IF NOT EXISTS jobqueue.schema_version (
    version    integer     PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);`

type migration struct {
	version int
	name    string
	sql     string
}

// Migrate creates the commitq tables, or upgrades them to the version this
// library needs. It is safe to call every time your app starts, even from
// several processes at once.
//
// Each migration runs in its own transaction. If one fails, the migrations
// before it stay applied, and the next call continues from there.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	migrations, err := loadMigrations(migrationFiles)
	if err != nil {
		return fmt.Errorf("commitq: load migrations: %w", err)
	}

	// Read committed lets each statement see what another process committed
	// while this one was waiting for the lock.
	txOptions := pgx.TxOptions{IsoLevel: pgx.ReadCommitted}

	for _, m := range migrations {
		err := pgx.BeginTxFunc(ctx, pool, txOptions, func(tx pgx.Tx) error {
			return applyMigration(ctx, tx, m)
		})
		if err != nil {
			return fmt.Errorf("commitq: migration %s: %w", m.name, err)
		}
	}
	return nil
}

// loadMigrations reads the SQL files in version order. File names look like
// 0001_init.sql and must be numbered from 1 without gaps.
func loadMigrations(files fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(files, "migrations")
	if err != nil {
		return nil, err
	}
	migrations := make([]migration, 0, len(entries))

	for i, entry := range entries {
		name := entry.Name()

		prefix, _, _ := strings.Cut(name, "_")
		version, err := strconv.Atoi(prefix)

		if err != nil {
			return nil, fmt.Errorf("%s: name must start with a number and an underscore", name)
		}
		if version != i+1 {
			return nil, fmt.Errorf("%s: expected version %d", name, i+1)
		}

		sql, err := fs.ReadFile(files, "migrations/"+name)
		if err != nil {
			return nil, err
		}
		migrations = append(migrations, migration{version: version, name: name, sql: string(sql)})
	}
	return migrations, nil
}

// applyMigration runs m unless the database already has it.
func applyMigration(ctx context.Context, tx pgx.Tx, m migration) error {
	// PostgreSQL releases this lock when the transaction ends.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLockID); err != nil {
		return fmt.Errorf("take lock: %w", err)
	}

	if _, err := tx.Exec(ctx, createVersionTableSQL); err != nil {
		return fmt.Errorf("create version table: %w", err)
	}

	var current int
	err := tx.QueryRow(ctx, "SELECT coalesce(max(version), 0) FROM jobqueue.schema_version").Scan(&current)
	if err != nil {
		return fmt.Errorf("read version: %w", err)
	}
	if current >= m.version {
		return nil
	}

	if _, err := tx.Exec(ctx, m.sql); err != nil {
		return fmt.Errorf("run SQL: %w", err)
	}

	if _, err := tx.Exec(ctx, "INSERT INTO jobqueue.schema_version (version) VALUES ($1)", m.version); err != nil {
		return fmt.Errorf("save version: %w", err)
	}
	return nil
}
