# Project 1: Postgres job queue

**Language:** Go · **Database:** PostgreSQL 15 or later · **Target:** `v0.1.0` in three weeks, C# client in week 4

## Goal

A Go library that runs background jobs using only PostgreSQL.

Many apps save data and then send a job to Redis or a message broker. If the app crashes between the two steps, the job is lost. Here, the job is a row saved in the same transaction as the data, so both are saved or neither is.

**The promise:** every committed job runs *at least once*, until it succeeds or uses up its attempts. A job can run more than once after a crash, so handlers must be idempotent. The library does not promise exactly-once processing.

## Scope of v0.1.0

**Build**

1. Database schema and migrations
2. Enqueue, with or without the caller's transaction
3. Workers that claim jobs safely
4. Leases, heartbeat and recovery of crashed jobs
5. Retries, dead jobs and manual retry
6. Unique jobs
7. Graceful shutdown
8. Sample app, tests and documentation

**Don't build yet**

Dashboard, cron jobs, `LISTEN/NOTIFY`, metrics, job chains, rate limits, automatic cleanup, benchmarks. If one of these feels urgent, open an issue and carry on.

## How a job moves

```text
enqueue --> available --claim--> running --success--> succeeded
                ^                   |
                |                   +-- failed or lease expired, attempts left --> available
                |                   |
                |                   +-- failed or lease expired, no attempts left --> dead
                |                                                                      |
                +------------------------------ manual retry --------------------------+
```

There is no separate "failed" state. A failed job with attempts left goes back to `available` with a later `run_at`.

## Schema

```sql
-- schema
CREATE SCHEMA IF NOT EXISTS jobqueue;

CREATE TABLE jobqueue.jobs (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue        text        NOT NULL DEFAULT 'default',
    kind         text        NOT NULL,
    payload      jsonb       NOT NULL,
    state        text        NOT NULL DEFAULT 'available',
    priority     smallint    NOT NULL DEFAULT 0,
    attempt      integer     NOT NULL DEFAULT 0,
    max_attempts integer     NOT NULL DEFAULT 10,
    run_at       timestamptz NOT NULL DEFAULT now(),
    locked_by    text,
    lease_until  timestamptz,
    unique_key   text,
    last_error   text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz,

    CHECK (state IN ('available', 'running', 'succeeded', 'dead')),
    CHECK (max_attempts > 0),
    CHECK (attempt BETWEEN 0 AND max_attempts),
    CHECK ((state = 'running') = (locked_by IS NOT NULL)),
    CHECK ((state = 'running') = (lease_until IS NOT NULL)),
    CHECK ((state IN ('succeeded', 'dead')) = (finished_at IS NOT NULL)),
    CHECK (kind <> ''),
    CHECK (queue <> '')
);

CREATE INDEX jobs_claim_idx
    ON jobqueue.jobs (queue, priority DESC, run_at, id)
    WHERE state = 'available';

CREATE INDEX jobs_lease_idx
    ON jobqueue.jobs (lease_until)
    WHERE state = 'running';

CREATE UNIQUE INDEX jobs_unique_idx
    ON jobqueue.jobs (queue, kind, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('available', 'running');
```

The migration tool also keeps a `jobqueue.schema_version` table.

## Core queries

All times come from the database clock, so workers with wrong clocks can't break leases.

**Claim.** The only place where `attempt` goes up.

```sql
-- claim: $1 queue, $2 batch size, $3 worker ID, $4 lease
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
RETURNING j.id, j.kind, j.payload, j.attempt, j.max_attempts;
```

**Heartbeat.** Zero rows means the lease was lost, so cancel the handler's context.

```sql
-- heartbeat: $1 job ID, $2 worker ID, $3 attempt, $4 lease
UPDATE jobqueue.jobs
SET lease_until = now() + $4::interval
WHERE id = $1 AND state = 'running' AND locked_by = $2 AND attempt = $3;
```

**Complete.** Zero rows means another worker owns the job now, so drop the result and log it.

```sql
-- complete: $1 job ID, $2 worker ID, $3 attempt
UPDATE jobqueue.jobs
SET state = 'succeeded', finished_at = now(),
    locked_by = NULL, lease_until = NULL
WHERE id = $1 AND state = 'running' AND locked_by = $2 AND attempt = $3;
```

**Fail.** Retry later, or mark the job dead.

```sql
-- fail: $1 job ID, $2 worker ID, $3 attempt, $4 error, $5 delay
UPDATE jobqueue.jobs
SET state       = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'available' END,
    run_at      = CASE WHEN attempt >= max_attempts THEN run_at ELSE now() + $5::interval END,
    finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
    last_error  = $4,
    locked_by = NULL, lease_until = NULL
WHERE id = $1 AND state = 'running' AND locked_by = $2 AND attempt = $3;
```

**Recover expired leases.** Every worker process runs this on a timer. It never changes `attempt`.

```sql
-- recover: $1 batch size
WITH expired AS (
    SELECT id
    FROM jobqueue.jobs
    WHERE state = 'running' AND lease_until < now()
    ORDER BY lease_until
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE jobqueue.jobs j
SET state       = CASE WHEN j.attempt >= j.max_attempts THEN 'dead' ELSE 'available' END,
    run_at      = CASE WHEN j.attempt >= j.max_attempts THEN j.run_at ELSE now() END,
    finished_at = CASE WHEN j.attempt >= j.max_attempts THEN now() END,
    last_error  = 'lease expired',
    locked_by = NULL, lease_until = NULL
FROM expired
WHERE j.id = expired.id
RETURNING j.id, j.state;
```

**Enqueue a unique job.** No returned row means an identical job is already waiting or running.

```sql
-- enqueue: $1 queue, $2 kind, $3 payload, $4 unique key
INSERT INTO jobqueue.jobs (queue, kind, payload, unique_key)
VALUES ($1, $2, $3, $4)
ON CONFLICT (queue, kind, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('available', 'running')
    DO NOTHING
RETURNING id;
```

## Go API

A target to aim for. Adjust it while building, and record why in `docs/design.md`.

```go
type SendEmail struct {
    UserID int64 `json:"user_id"`
}

func (SendEmail) Kind() string { return "send_email" }

// Enqueue with business data, in one transaction.
tx, err := pool.Begin(ctx)
// ... insert the user with tx ...
res, err := client.EnqueueTx(ctx, tx, SendEmail{UserID: id}, jobqueue.Options{
    Queue:     "email",
    UniqueKey: fmt.Sprintf("welcome:%d", id),
})
// res.Duplicate is true when an identical job already exists.
err = tx.Commit(ctx)

// Run workers.
w, err := jobqueue.NewWorker(pool, jobqueue.Config{
    Queues: map[string]int{"email": 10}, // queue name and concurrency
})
jobqueue.Handle(w, func(ctx context.Context, job jobqueue.Job[SendEmail]) error {
    return sendWelcomeEmail(ctx, job.Args.UserID)
})
err = w.Run(ctx) // returns after a graceful shutdown
```

**Defaults**

| Setting | Default |
| --- | --- |
| Lease | 60 seconds |
| Heartbeat | every 20 seconds |
| Recovery check | every 15 seconds |
| Poll when idle | every 1 second, with jitter |
| Max attempts | 10 |
| Retry delay | 1 second, doubling each attempt, up to 1 hour, plus or minus 20% |
| Shutdown timeout | 30 seconds |

## Rules to keep

1. Never hold a database transaction open while a handler runs.
2. Only the claim query increases `attempt`.
3. Heartbeat, complete and fail always check worker ID **and** attempt.
4. Each process start creates a new random worker ID.
5. Claim only as many jobs as there are free slots.
6. A panic in a handler counts as a failed attempt. It must not stop the worker.
7. An unknown job kind counts as a failed attempt, with a clear error.

## Plan and issues

### Week 1: enqueue and run

- [ ] #1 Repository, license, lint, CI and `docker-compose.yml`
- [ ] #2 Migrations and schema
- [ ] #3 `Enqueue` and `EnqueueTx` with options
- [ ] #4 Claim query and typed handlers
- [ ] #5 Worker loop with concurrency per queue
- [ ] #6 Complete and fail queries
- [ ] #7 Integration test setup with a real PostgreSQL

**Result:** a job enqueued in a transaction is run by a worker.

### Week 2: survive failures

- [ ] #8 Retry delay with jitter
- [ ] #9 Dead jobs and manual retry
- [ ] #10 Heartbeat and lost-lease cancellation
- [ ] #11 Recovery of expired leases
- [ ] #12 Panic and unknown-kind handling
- [ ] #13 Unique jobs
- [ ] #14 Graceful shutdown

**Result:** a killed worker's jobs are finished by another worker.

### Week 3: prove it and release

- [ ] #15 Concurrency test
- [ ] #16 Crash test with real processes
- [ ] #17 Database restart test
- [ ] #18 Sample app: sign-up that sends a welcome email to a fake mail service
- [ ] #19 README and `docs/design.md`
- [ ] #20 Release `v0.1.0`

**Result:** a stranger can run it and see it recover from a crash.

### Week 4: C# client, released as v0.2.0

- [ ] #21 .NET 10 client that enqueues inside an `NpgsqlTransaction`
- [ ] #22 Cross-language test
- [ ] #23 C# sample and README section

## Acceptance criteria

`v0.1.0` is complete only when every box in sections A to F is ticked. Each behaviour in A to E needs an automated test.

### A. Enqueue

- [ ] **A1** If the caller's transaction commits, the job exists and runs.
- [ ] **A2** If the caller's transaction rolls back, the job doesn't exist.
- [ ] **A3** A job with a future `run_at` never starts before that time.
- [ ] **A4** When 50 callers enqueue the same unique key at once, exactly one job is created and the other 49 get `Duplicate = true`.
- [ ] **A5** After that job succeeds, the same key can be enqueued again.

### B. Claim and run

- [ ] **B1** With 20 workers, 50,000 jobs and no crashes, every job succeeds and each handler runs exactly once.
- [ ] **B2** Among jobs that are ready in one queue, a single worker takes higher priority first, then the earlier `run_at`.
- [ ] **B3** Running handlers never exceed the queue's concurrency setting.
- [ ] **B4** A worker never runs jobs from a queue it wasn't given.

### C. Retries and dead jobs

- [ ] **C1** A handler that fails twice and then succeeds ends as `succeeded` with `attempt = 3`.
- [ ] **C2** A handler that always fails runs exactly `max_attempts` times, then the job is `dead` with its last error saved.
- [ ] **C3** Retry delays grow as documented and never pass the maximum by more than the jitter.
- [ ] **C4** A panic is recorded as a failure, and the worker continues with other jobs.
- [ ] **C5** Manually retrying a dead job resets its attempts, and it runs again.

### D. Crashes and leases

- [ ] **D1** After `kill -9` on a worker process, its jobs start on another worker within the lease time plus the recovery interval plus the poll interval.
- [ ] **D2** A healthy job that runs for three times the lease length runs once and isn't taken by another worker.
- [ ] **D3** A worker that lost its lease can't complete, fail or extend the job. Its handler's context is cancelled.
- [ ] **D4** A job that kills its worker every time becomes `dead` after `max_attempts`, and doesn't loop forever.
- [ ] **D5** Crash test: three worker processes, 10,000 jobs, and one worker killed and replaced every few seconds. In the end every job has succeeded and none is stuck in `running`. Set `max_attempts` high enough that kills alone can't use it up.
- [ ] **D6** When PostgreSQL restarts, workers reconnect without a manual restart and no committed job is lost.

### E. Shutdown

- [ ] **E1** On `SIGTERM`, the worker stops claiming at once and finishes current jobs that end within the timeout.
- [ ] **E2** Jobs still running at the timeout have their context cancelled and go back to the queue. The attempt still counts.
- [ ] **E3** After a normal shutdown, no job is left in `running` for that worker.

### F. Quality and release

- [ ] **F1** All tests pass with Go's race detector on.
- [ ] **F2** CI passes on the oldest and newest PostgreSQL versions supported by the project.
- [ ] **F3** The crash test passes 10 times in a row.
- [ ] **F4** From a fresh clone, the sample app runs with five commands or fewer.
- [ ] **F5** The README explains at-least-once delivery, idempotent handlers, known limits and how this differs from River.
- [ ] **F6** `docs/design.md` covers `SKIP LOCKED`, leases, the attempt check and the failure table below.
- [ ] **F7** Every exported type and function has a doc comment.
- [ ] **F8** `v0.1.0` is tagged, has a changelog and installs with `go get`.
- [ ] **F9** Git history has no secrets or employer code.

### G. C# client (v0.2.0, not needed for v0.1.0)

- [ ] **G1** A job enqueued from C# is processed by a Go worker with the same payload.
- [ ] **G2** Rolling back the C# transaction removes the job.
- [ ] **G3** Unique keys work across both languages.
- [ ] **G4** The client returns a clear error if the schema version isn't supported.

## Failure cases to explain in the design doc

| What goes wrong | What should happen |
| --- | --- |
| App crashes before commit | Neither the data nor the job is saved |
| Worker crashes before the handler finishes | Lease expires and the job runs again |
| Worker crashes after the work, before saving success | The job runs again, so the handler must be idempotent |
| Worker pauses, loses its lease, then wakes up | Its update matches zero rows and is ignored |
| Database is down | Workers wait and reconnect |
| A bad job crashes every worker | It becomes dead after its last attempt |
| High-priority jobs never stop arriving | Low-priority jobs can wait forever; use separate queues |

## Known limits of v0.1.0

- Finished jobs stay in the table until you delete them.
- Workers poll, so an idle queue can take about a second to start a job.
- Priority is not fair: a busy high-priority stream can starve the rest.

## Be ready to answer in an interview

1. Why PostgreSQL instead of Redis or Kafka, and when would you switch?
2. What does `SKIP LOCKED` do, and what happens without it?
3. Why is exactly-once processing not promised?
4. Why check both the worker ID and the attempt number?
5. How do you choose the lease length?
6. What breaks first at 10 times the load?
