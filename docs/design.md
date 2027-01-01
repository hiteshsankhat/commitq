# Design decisions

## `NewWorker` returns an error

The spec's first version returned only `*Worker`. It now returns `(*Worker, error)`, so an invalid setting is reported at startup, before any job is claimed.
