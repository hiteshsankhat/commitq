# Week 2: survive failures

**Result:** a killed worker's jobs are finished by another worker.

[Back to the plan](README.md)

## #8 Retry delay with jitter

**Depends on:** #6

- [ ] **8.1** Write the delay function: 1 second, doubling each attempt, up to 1 hour, plus or minus 20% → `backoff.go`
- [ ] **8.2** Guard against overflow at high attempt numbers
- [ ] **8.3** Pass the random source in, so tests are repeatable
- [ ] **8.4** Use it in the fail path in place of the fixed delay
- [ ] **8.5** Test the range for each attempt, including very large ones → `backoff_test.go`
- [ ] **8.6** Test a handler that fails twice and then succeeds

**Deliverable:** failed jobs wait longer after each attempt.

**Covers**
- **C1** two failures then success ends as `succeeded` with `attempt = 3`
- **C3** delays grow as documented and stay within the maximum plus jitter

## #9 Dead jobs and manual retry

**Depends on:** #8

- [ ] **9.1** Test that a job which always fails runs exactly `max_attempts` times, then is `dead` with its last error
- [ ] **9.2** Write the retry query: only from `dead`, back to `available`, with `attempt = 0`, `run_at = now()` and `finished_at` cleared → `store.go`
- [ ] **9.3** Expose `client.Retry(ctx, id)`, with clear errors for "not found" and "not dead" → `client.go`
- [ ] **9.4** Handle a unique key clash: if an identical job is already waiting or running, the unique index rejects the retry. Return a clear error
- [ ] **9.5** Test all of these paths

**Deliverable:** dead jobs are kept and can be run again.

**Covers**
- **C2** always failing means exactly `max_attempts` runs, then `dead`
- **C5** manual retry resets attempts and the job runs again

## #10 Heartbeat and lost-lease cancellation

**Depends on:** #5

- [ ] **10.1** Write the heartbeat query, which reports whether it matched a row → `store.go`
- [ ] **10.2** Run a heartbeat for each running job and stop it when the handler returns → `heartbeat.go`
- [ ] **10.3** When zero rows match, cancel the handler's context with a "lease lost" cause
- [ ] **10.4** When heartbeats fail because the database is down, keep trying, and cancel the handler once the lease time has passed
- [ ] **10.5** After a lost lease, never send complete or fail for that run. Manual retry resets `attempt` to 0, so the same worker could later hold the same job with the same attempt number, and the SQL check alone would accept the old result
- [ ] **10.6** Test a job that runs for three times a short test lease while a second worker is active
- [ ] **10.7** Test that taking the lease away cancels the context and blocks heartbeat, complete and fail

**Deliverable:** long jobs keep their lease, and workers notice when they lose one.

**Covers**
- **D2** a healthy long job runs once
- **D3** a worker that lost its lease can't change the job, and its handler is cancelled

## #11 Recovery of expired leases

**Depends on:** #10

- [ ] **11.1** Write the recover query → `store.go`
- [ ] **11.2** Run it on a timer in every worker, every 15 seconds by default with some jitter → `recovery.go`
- [ ] **11.3** If a full batch was recovered, run again at once
- [ ] **11.4** Log each recovered job with its ID and new state
- [ ] **11.5** Test that an expired job becomes `available`, or `dead` on its last attempt, and that `attempt` doesn't change
- [ ] **11.6** Test that two workers recovering at once handle each job once
- [ ] **11.7** Test a job whose worker disappears on every attempt

**Deliverable:** jobs from a crashed worker return to the queue.

**Covers**
- **D4** a job that kills its worker every time becomes `dead`
- the recovery part of **D1**, which #16 proves with real processes

## #12 Panic and unknown-kind handling

**Depends on:** #6, #5

- [ ] **12.1** Recover from handler panics and fail the attempt with the panic message → `worker.go`
- [ ] **12.2** Log the stack trace, and save a shortened version in `last_error`
- [ ] **12.3** Fail unknown kinds with an error that names the kind
- [ ] **12.4** Check that a panic stops the heartbeat and frees the slot
- [ ] **12.5** Test that other jobs still run after a panic and after an unknown kind

**Deliverable:** a bad job can't stop a worker.

**Covers:** **C4** a panic is a failure and the worker continues

## #13 Unique jobs

**Depends on:** #3, #6

- [ ] **13.1** Return `Duplicate = true` when the insert returns no row
- [ ] **13.2** Decide whether the result includes the existing job's ID, and record the reason in `docs/design.md`
- [ ] **13.3** Test 50 callers using the same key at once → `unique_test.go`
- [ ] **13.4** Test using the key again after success, and after `dead`
- [ ] **13.5** Test that the same key in another queue or kind isn't a duplicate
- [ ] **13.6** Document that an enqueue waits while another open transaction holds the same key, so transactions should be short

**Deliverable:** identical waiting or running jobs are created once.

**Covers**
- **A4** 50 callers, one job, 49 duplicates
- **A5** the key can be used again after success

## #14 Graceful shutdown

**Depends on:** #10, #12

- [ ] **14.1** When `Run`'s context ends, stop claiming at once → `worker.go`
- [ ] **14.2** Keep handlers and heartbeats running on a separate context for up to the shutdown timeout
- [ ] **14.3** At the timeout, cancel the remaining handlers and return their jobs to the queue with no delay. The attempt still counts
- [ ] **14.4** Decide what happens to a job on its last attempt at the timeout. The fail query makes it `dead`, while criterion E2 says it goes back to the queue. Record the decision in `docs/design.md`
- [ ] **14.5** Return from `Run` even if a handler ignores cancellation, and document that risk
- [ ] **14.6** Show `signal.NotifyContext` with `SIGTERM` in the package example → `example_test.go`
- [ ] **14.7** Test a job that finishes in time, a job that doesn't, and a handler that ignores cancellation

**Deliverable:** deploys and restarts don't leave jobs stuck.

**Covers**
- **E1** stop claiming at once and finish current jobs
- **E2** jobs still running at the timeout are cancelled and returned
- **E3** no job stays `running` for that worker

## Week 2 check

- [ ] Start two workers, run `kill -9` on one by hand, and watch the other finish its jobs
- [ ] All tests pass with the race detector on
- [ ] You can explain why both the worker ID and the attempt number are checked
