# Week 3: prove it and release

**Result:** a stranger can run it and see it recover from a crash.

[Back to the plan](README.md)

## #15 Concurrency test

**Depends on:** week 2

- [ ] **15.1** Insert 50,000 jobs in bulk → `concurrency_test.go`
- [ ] **15.2** Run 20 workers and count how often each job's handler runs
- [ ] **15.3** Check that every job succeeded and ran exactly once
- [ ] **15.4** Keep the connection count below the server's limit
- [ ] **15.5** Skip it with `go test -short`, and run it in CI with the race detector

**Deliverable:** a repeatable test showing that workers don't share jobs.

**Covers:** **B1** 20 workers, 50,000 jobs, each handled exactly once without crashes

## #16 Crash test with real processes

**Depends on:** #15

- [ ] **16.1** Write a small worker program for the test → `test/crash/worker/main.go`
- [ ] **16.2** Record each handler run in a separate table, so repeated runs are visible
- [ ] **16.3** Write the controller, which starts three workers, then kills and replaces one every few seconds → `test/crash/crash_test.go`
- [ ] **16.4** Process 10,000 jobs with a short lease and a high `max_attempts`, so kills alone can't use up the attempts
- [ ] **16.5** Check that every job succeeded and none is `running`. Print kills, recovered jobs and repeated runs
- [ ] **16.6** Add a test that times how long one killed worker's jobs take to start elsewhere
- [ ] **16.7** Add `make crash-test`, and run it 10 times in a row

**Deliverable:** one command that anyone can run to see crash recovery.

**Covers**
- **D1** jobs restart within lease + recovery interval + poll interval
- **D5** 10,000 jobs survive repeated kills
- **F3** the crash test passes 10 times in a row

## #17 Database restart test

**Depends on:** #16

- [ ] **17.1** Restart the PostgreSQL container while jobs are being enqueued and run → `test/crash/restart_test.go`
- [ ] **17.2** Keep a list of jobs whose commit was confirmed
- [ ] **17.3** Check that workers reconnect by themselves and every confirmed job succeeds
- [ ] **17.4** Check that retries against the stopped database are spaced out and don't flood the log

**Deliverable:** a test showing that a database restart loses nothing.

**Covers:** **D6** workers reconnect and no committed job is lost

## #18 Sample app

**Depends on:** week 2

- [ ] **18.1** Write a sign-up endpoint that saves the user and the email job in one transaction → `examples/signup/`
- [ ] **18.2** Write a fake mail service that stores messages and can be told to fail
- [ ] **18.3** Make the email handler idempotent by giving each message a stable key
- [ ] **18.4** Run the app, worker, mail service and database with Docker Compose
- [ ] **18.5** Write the steps to sign up, kill the worker and see the email still arrive → `examples/signup/README.md`
- [ ] **18.6** Time the steps from a fresh clone and count the commands

**Deliverable:** a working demo that uses synthetic data only.

**Covers:** **F4** the sample runs from a fresh clone with five commands or fewer

## #19 README and design document

**Depends on:** #16, #17, #18

- [ ] **19.1** Replace the planning README with a quick start, a diagram and known limits → `README.md`
- [ ] **19.2** Explain at-least-once delivery and show an idempotent handler
- [ ] **19.3** Explain honestly how this differs from River, and when to choose River. Check River's current features first
- [ ] **19.4** Explain `SKIP LOCKED`, leases, the worker ID and attempt check, and decisions made along the way → `docs/design.md`
- [ ] **19.5** Add the spec's table of seven failure cases, with a link to the test for each where one exists
- [ ] **19.6** Check doc comments on every exported name, and turn on the lint rule for them
- [ ] **19.7** Write your own answers to the spec's six interview questions. Keep them private, or add them to the design document

**Deliverable:** documents that let a stranger use and judge the library.

**Covers**
- **F5** README content
- **F6** design document content
- **F7** doc comments

## #20 Release `v0.1.0`

**Depends on:** all of the above

- [ ] **20.1** Tick every criterion in sections A to F, with the test that proves it
- [ ] **20.2** Run all tests with the race detector on both PostgreSQL versions
- [ ] **20.3** Scan the full Git history for secrets and check it for employer code
- [ ] **20.4** Write the changelog → `CHANGELOG.md`
- [ ] **20.5** Tag `v0.1.0`, push the tag and create the GitHub release
- [ ] **20.6** Install it with `go get` in an empty project and run one job

**Deliverable:** a published `v0.1.0`.

**Covers**
- **F1** tests pass with the race detector
- **F2** CI passes on the oldest and newest supported PostgreSQL
- **F8** tag, changelog and `go get`
- **F9** clean history

## Week 3 check

- [ ] Ask someone else to run the sample from the README, and fix whatever stops them
