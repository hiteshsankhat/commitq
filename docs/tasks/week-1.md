# Week 1: enqueue and run

**Result:** a job enqueued in a transaction is run by a worker.

Tasks are listed in working order. [Back to the plan](README.md)

## #1 Repository, license, lint, CI and Docker Compose

**Depends on:** nothing

- [x] **1.1** Create the GitHub repository and push → repository URL
- [x] **1.2** Run `go mod init` with the repository path and add `pgx/v5` → `go.mod`, `go.sum`
- [x] **1.3** Add an MIT or Apache-2.0 license → `LICENSE`
- [x] **1.4** Add a PostgreSQL service with a health check → `docker-compose.yml`. Use host port 5433 so it doesn't clash with a local PostgreSQL
- [x] **1.5** Configure the linter → `.golangci.yml`. It must be built with a Go version at least as new as the one in `go.mod`, or it refuses to run
- [ ] **1.6** Add `up`, `down`, `test` and `lint` commands → `Makefile`
- [ ] **1.7** Run lint and `go test -race` on every pull request, against PostgreSQL 15 and the newest stable version → `.github/workflows/ci.yml`
- [x] **1.8** Open one issue per task in this plan → issues #1 to #23

**Deliverable:** a repository where `make up` starts PostgreSQL and CI is green.

**Covers:** the CI setup for F1 and F2

## #2 Migrations and schema

**Depends on:** #1

- [ ] **2.1** Write the schema, `jobs` table, checks and three indexes from the spec → `migrations/0001_init.sql`
- [ ] **2.2** Embed the SQL files in the library with `go:embed` → `migrate.go`
- [ ] **2.3** Create `jobqueue.schema_version` and read the current version from it
- [ ] **2.4** Write `Migrate(ctx, pool)`, which applies each missing migration in its own transaction
- [ ] **2.5** Take a PostgreSQL advisory lock while migrating, so two processes can start together
- [ ] **2.6** Test a first run, a second run that changes nothing, and two runs at the same time → `migrate_test.go` (move onto the #7 helper once it exists)

**Deliverable:** one function call that creates or upgrades the database.

## #7 Integration test setup with a real PostgreSQL

**Depends on:** #2

- [ ] **7.1** Write a helper that creates a fresh, migrated database for each test and drops it afterwards → `internal/testdb/testdb.go`
- [ ] **7.2** Read the server address from `TEST_DATABASE_URL`, defaulting to the Compose service. If it can't connect, fail with a message that says how to start it
- [ ] **7.3** Add helpers to insert a job in any state, read it back, and wait for a condition with a timeout. Don't use fixed sleeps
- [ ] **7.4** Test that the table rejects bad rows, such as `running` without a lease → `schema_test.go`
- [ ] **7.5** Confirm tests can run in parallel without seeing each other's jobs

**Deliverable:** `make test` runs isolated tests on a real database, locally and in CI.

## #3 `Enqueue` and `EnqueueTx` with options

**Depends on:** #2, #7

- [ ] **3.1** Define the job argument interface with `Kind() string` → `job.go`
- [ ] **3.2** Define `Options`: queue, priority, run time, max attempts and unique key → `options.go`
- [ ] **3.3** Validate input: empty kind, negative max attempts, payload that can't become JSON
- [ ] **3.4** Write the insert query. The spec's version has only four columns, so add priority, `run_at` and `max_attempts`, with `now()` from the database when no run time is given
- [ ] **3.5** Write `EnqueueTx(ctx, tx, args, opts)`, which never commits or rolls back the caller's transaction → `client.go`
- [ ] **3.6** Write `Enqueue(ctx, args, opts)` using the same code path, and return a result with `ID` and `Duplicate`
- [ ] **3.7** Test commit, rollback, defaults and every option → `client_test.go`

`UniqueKey` is stored now. Its full behaviour is tested in #13.

**Deliverable:** a client that saves a job with the caller's data.

**Covers**
- **A1** (first half) after commit, the job exists
- **A2** after rollback, it doesn't

## #4 Claim query and typed handlers

**Depends on:** #3

- [ ] **4.1** Write the claim function with the spec's `FOR UPDATE SKIP LOCKED` query → `store.go`
- [ ] **4.2** Define `Job[T]` with ID, attempt, max attempts and typed `Args`
- [ ] **4.3** Write `Handle[T]`, which registers one handler per kind and rejects duplicates → `handler.go`
- [ ] **4.4** Decode the payload into `T`. A decoding error is a failed attempt
- [ ] **4.5** Test that two open transactions claiming at once get different jobs
- [ ] **4.6** Test order, queue filter and future `run_at` → `store_test.go`. Claim one job at a time when testing order, because `RETURNING` doesn't guarantee row order within a batch

**Deliverable:** jobs can be claimed safely and passed to a typed handler.

**Covers**
- **A3** a future job never starts early
- **B2** higher priority first, then earlier `run_at`
- **B4** only jobs from the given queues

## #6 Complete and fail queries

**Depends on:** #4

- [ ] **6.1** Write the complete function, which reports whether it matched a row → `store.go`
- [ ] **6.2** Write the fail function with error text and delay. Use a fixed 1-second delay until #8
- [ ] **6.3** When zero rows match, drop the result and log it. This isn't an error for the caller
- [ ] **6.4** Limit the length of saved error text
- [ ] **6.5** Test success, failure with attempts left, and failure on the last attempt
- [ ] **6.6** Test that a wrong worker ID or an old attempt number changes nothing

**Deliverable:** every claimed job can reach its next state, and stale workers can't change it.

**Covers:** the complete and fail parts of **D3**

## #5 Worker loop with concurrency per queue

**Depends on:** #4, #6

- [ ] **5.1** Define `Config` with the spec's defaults, and reject bad values such as a heartbeat longer than the lease → `config.go`
- [ ] **5.2** Create a random worker ID each time a worker starts
- [ ] **5.3** Write one polling loop per queue that claims only as many jobs as there are free slots → `worker.go`
- [ ] **5.4** Run each job in a goroutine, then complete or fail it. Hold no transaction while the handler runs
- [ ] **5.5** When the queue is empty, wait about 1 second with jitter. When a full batch arrives, claim again as soon as a slot is free
- [ ] **5.6** On a database error, log it, wait and try again. Don't exit
- [ ] **5.7** Write a basic `Run(ctx)` that stops when the context ends. Full shutdown comes in #14
- [ ] **5.8** Test end to end: enqueue in a transaction, run, succeed. Record the highest number of handlers running at once → `worker_test.go`

**Deliverable:** the week 1 result, shown by one end-to-end test.

**Covers**
- **A1** (second half) the committed job runs
- **B3** running handlers never exceed the queue's limit

## Week 1 check

- [ ] The end-to-end test passes in CI on both PostgreSQL versions
- [ ] A rolled-back transaction leaves no job
- [ ] You can explain what `SKIP LOCKED` does and what happens without it
