# ferryq

A distributed task queue in Go that uses PostgreSQL as its only dependency.

Work in progress. Goals:

- at-least-once delivery, with leases so a crashed worker never loses a job
- retries with exponential backoff, then a dead-letter state
- jobs enqueued in the same transaction as your own data
- metrics and manifests to run it on Kubernetes

## Development

Tests run against a real PostgreSQL. Point them at an empty database:

```sh
export FERRYQ_TEST_DATABASE_URL=postgres://ferryq:ferryq@localhost:5432/ferryq_test
go test ./...
```
