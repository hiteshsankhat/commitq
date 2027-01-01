// Package testdb provides temporary PostgreSQL databases for tests.
package testdb

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// defaultURL points to the PostgreSQL service in docker-compose.yml.
const defaultURL = "postgres://commitq:commitq@localhost:5433/commitq?sslmode=disable"

// New creates an empty database for one test and drops it afterwards.
// It uses the server in TEST_DATABASE_URL, or the Docker Compose service if
// that is not set.
func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := t.Context()

	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		url = defaultURL
	}

	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("parse test database URL: %v", err)
	}
	t.Cleanup(admin.Close)
	if err := admin.Ping(ctx); err != nil {
		t.Fatalf("connect to PostgreSQL (run \"make up\" to start it): %v", err)
	}

	name := "commitq_test_" + strings.ToLower(rand.Text())
	quotedName := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+quotedName); err != nil {
		t.Fatalf("create test database: %v", err)
	}
	t.Cleanup(func() {
		// t.Context() is already cancelled when cleanup runs.
		_, err := admin.Exec(context.Background(), "DROP DATABASE "+quotedName+" WITH (FORCE)")
		if err != nil {
			t.Errorf("drop test database: %v", err)
		}
	})

	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse test database URL: %v", err)
	}
	config.ConnConfig.Database = name

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// NewMigrated is like New, but also runs migrate on the new database.
//
// Tests pass in commitq.Migrate. Importing it here would create an import
// cycle with the tests in package commitq.
func NewMigrated(t *testing.T, migrate func(context.Context, *pgxpool.Pool) error) *pgxpool.Pool {
	t.Helper()

	pool := New(t)
	if err := migrate(t.Context(), pool); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	return pool
}
