# commitq

A Go library that runs background jobs using only PostgreSQL. The job commits with your data.

> **Status:** planning. There is no usable code yet. See the [task plan](docs/tasks/README.md) for progress.

## Why

Many apps save data and then send a job to Redis or a message broker. If the app crashes between the two steps, the job is lost. With commitq, the job is a row saved in the same transaction as the data, so both are saved or neither is.

## The promise

Every committed job runs **at least once**, until it succeeds or uses up its attempts.

A job can run more than once after a crash, so handlers must be idempotent: running one twice must have the same effect as running it once. commitq does not promise exactly-once processing.

## Planned for v0.1.0

- Enqueue inside your own transaction, or without one
- Typed job handlers
- Many workers sharing a queue safely, with `FOR UPDATE SKIP LOCKED`
- Queues, priorities and delayed start
- Leases and heartbeats, so a crashed worker's jobs are picked up again
- Retries with backoff, dead jobs and manual retry
- Unique jobs
- Graceful shutdown

A C# client that enqueues into the same tables is planned for v0.2.0.

## How a job moves

```mermaid
stateDiagram-v2
    [*] --> available: enqueue
    available --> running: claim
    running --> succeeded: success
    running --> available: failed or lease expired, attempts left
    running --> dead: failed or lease expired, no attempts left
    dead --> available: manual retry
    succeeded --> [*]
```

## Requirements

- Go
- PostgreSQL 15 or later
- Docker, for local development and tests

## Known limits of v0.1.0

- Finished jobs stay in the table until you delete them.
- Workers poll, so an idle queue can take about a second to start a job.
- Priority is not fair: a busy high-priority stream can starve the rest. Use separate queues.
