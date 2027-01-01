# Task plan

23 tasks over four weeks. Each task is one GitHub issue and one pull request, and each sub-task leaves something you can point to: a file, a function or a passing test.

| Week | Tasks | Result |
| --- | --- | --- |
| [1: enqueue and run](week-1.md) | #1 to #7 | A job enqueued in a transaction is run by a worker |
| [2: survive failures](week-2.md) | #8 to #14 | A killed worker's jobs are finished by another worker |
| [3: prove it and release](week-3.md) | #15 to #20 | A stranger can run it and see it recover from a crash. `v0.1.0` is released |
| [4: C# client](week-4.md) | #21 to #23 | C# enqueues, Go processes. `v0.2.0` is released |

Codes such as **A1** and **D3** are the acceptance criteria in the project spec (`SPEC.md`). That file also holds the full schema and SQL for each query.

## Working order

Do the tasks in the order the week files list them. Week 1 is deliberately not in number order: the test setup (#7) comes straight after the schema (#2), so every later task can be tested against a real database. Complete and fail (#6) comes before the worker loop (#5), which needs them.

```text
Week 1   #1 -> #2 -> #7 -> #3 -> #4 -> #6 -> #5
Week 2   #8 -> #9 -> #10 -> #11 -> #12 -> #13 -> #14
Week 3   #15 -> #16 -> #17 -> #18 -> #19 -> #20
Week 4   #21 -> #22 -> #23
```

## A task is done when

- [ ] Every sub-task is ticked
- [ ] Each acceptance criterion it lists has an automated test, where it describes behaviour
- [ ] `go test -race ./...` and the linter pass locally and in CI
- [ ] New exported names have doc comments
- [ ] The pull request is merged and the issue is closed

## Rules to check in every review

1. No database transaction stays open while a handler runs.
2. Only the claim query increases `attempt`.
3. Heartbeat, complete and fail check worker ID **and** attempt.
4. Each process start creates a new random worker ID.
5. A worker claims only as many jobs as it has free slots.
6. A handler panic is a failed attempt and never stops the worker.
7. An unknown job kind is a failed attempt with a clear error.

## Planned layout

```text
commitq/
  *.go                  public package: client, worker, options
  migrations/           SQL files, embedded in the library
  internal/testdb/      test database helper
  test/crash/           crash and database restart tests
  examples/signup/      sample app
  csharp/               C# client (week 4)
  docs/design.md        decisions and failure cases
  docs/tasks/           this plan
```

The Go package is named `commitq`. The database schema keeps the name `jobqueue` from the spec.

## Not in v0.1.0

Dashboard, cron jobs, `LISTEN/NOTIFY`, metrics, job chains, rate limits, automatic cleanup and benchmarks. If one feels urgent, open an issue and carry on.
