# Week 4: C# client

**Result:** C# enqueues a job and a Go worker runs it. Released as `v0.2.0`.

The client only enqueues. Workers stay in Go. [Back to the plan](README.md)

## #21 .NET 10 client

**Depends on:** #20

- [ ] **21.1** Create the solution, library and test projects → `csharp/`
- [ ] **21.2** Define the job type, options and result to match the Go names and defaults
- [ ] **21.3** Write `EnqueueAsync`, which takes the caller's `NpgsqlTransaction` and never commits it
- [ ] **21.4** Use the same insert SQL as Go, including the unique key conflict rule
- [ ] **21.5** Read `jobqueue.schema_version`, and throw a clear error if it is missing or unsupported
- [ ] **21.6** Test commit, rollback, options, duplicates and a wrong schema version
- [ ] **21.7** Build and test it in CI → `.github/workflows/ci.yml`

**Deliverable:** a tested C# library that enqueues into the same tables.

**Covers**
- **G2** rollback removes the job
- **G4** a clear error for an unsupported schema version

## #22 Cross-language test

**Depends on:** #21

- [ ] **22.1** Agree the JSON rules: field names, dates, large numbers and nulls → section in `docs/design.md`
- [ ] **22.2** Write a small C# program that enqueues known payloads → `test/crosslang/`
- [ ] **22.3** Run a Go worker on them and compare every field, including Unicode text and 64-bit integers
- [ ] **22.4** Enqueue the same unique key from both languages, in both orders
- [ ] **22.5** Run the test in CI

**Deliverable:** a test showing that both languages follow the same contract.

**Covers**
- **G1** a Go worker receives the same payload
- **G3** unique keys work across both languages

## #23 C# sample, README section and release

**Depends on:** #22

- [ ] **23.1** Write a small C# app that saves data and a job in one transaction → `examples/csharp/`
- [ ] **23.2** Process its job with the Go worker from the sign-up sample
- [ ] **23.3** Add a C# section with a short example → `README.md`
- [ ] **23.4** Update the changelog, tag `v0.2.0` and create the release

**Deliverable:** a published `v0.2.0` with a C# sample.

## Week 4 check

- [ ] Every criterion in section G has a passing test
- [ ] The Go sample still runs from a fresh clone with five commands or fewer
