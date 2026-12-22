# ferryq

[![CI](https://github.com/juandguzCasadiego/ferryq/actions/workflows/ci.yml/badge.svg)](https://github.com/juandguzCasadiego/ferryq/actions/workflows/ci.yml)

A distributed task queue in Go that needs only PostgreSQL. Use it as a library
inside a Go service, or run it as a server with an HTTP API.

- **Survives crashes.** Workers hold jobs on a lease. If one dies, another
  takes over its jobs. A test [kills real worker processes](crash_test.go) with
  `SIGKILL` to check that none are lost.
- **Transactional.** Enqueue a job in the same transaction as your data, and
  either both are saved or neither is.
- **Retries** with exponential backoff and jitter, then a dead state that you
  can inspect and requeue.
- **Priorities, delays and unique keys.**
- **Ready to operate.** Prometheus metrics, health checks, graceful shutdown,
  and Kubernetes manifests that CI deploys to a real cluster.

On a 2 vCPU machine shared with PostgreSQL, 4 workers process about 4,400 empty
jobs per second. See [the benchmarks](docs/benchmarks.md) for method and
latency.

## Try it

You need Docker.

```sh
docker compose up --build --detach
./scripts/smoke.sh   # enqueues a job and waits until it is done
```

Or call the API yourself:

```sh
curl -H "Authorization: Bearer local-dev-token-123" \
  -d '{"kind": "sleep", "payload": {"ms": 500}, "priority": 5}' \
  http://localhost:8080/v1/jobs
```

## How it works

```mermaid
stateDiagram-v2
    [*] --> pending: enqueue
    pending --> running: claim, attempt + 1
    running --> done: success
    running --> pending: failure or expired lease
    running --> dead: out of attempts
    dead --> pending: requeue
```

**Claiming.** Workers select due jobs with `FOR UPDATE SKIP LOCKED`, so they
never wait for each other or take the same job.

**Leases.** A claim lasts 30 seconds by default, and the worker renews it while
the job runs. Every worker also looks for expired leases and puts those jobs
back in the queue.

**Fencing.** A worker can stall for longer than its lease and then come back.
Each claim raises the job's attempt number, and every later write must match
it, so the late worker cannot overwrite the result of the new one.

**Delivery is at least once.** A worker can die after doing the work but before
saving the result, and then the job runs again. Handlers must be idempotent.

## HTTP API

Every request needs `Authorization: Bearer <FERRYQ_API_TOKEN>`.

| Request                      | Does                                                                  |
| ---------------------------- | --------------------------------------------------------------------- |
| `POST /v1/jobs`              | Enqueues a job. 201 if created, 200 if its unique key is already active |
| `GET /v1/jobs/{id}`          | Returns a job                                                         |
| `GET /v1/jobs`               | Lists jobs, newest first. Filters: `queue`, `state`, `before`, `limit` |
| `POST /v1/jobs/{id}/requeue` | Gives a dead job 5 more attempts                                      |

Only `kind` is required to enqueue. The other fields are `queue`, `payload`,
`priority`, `delay_seconds`, `max_attempts` and `unique_key`.

The bundled worker runs two kinds of job: `sleep`, for demos, and `webhook`,
which sends a POST request to an allowed host.

## Use it as a library

[example_test.go](example_test.go) shows how to enqueue inside a transaction
and how to run a worker with your own handlers. Create the tables first with
`ferryq migrate`.

## Settings

| Variable               | Default   | Meaning                                                  |
| ---------------------- | --------- | -------------------------------------------------------- |
| `DATABASE_URL`         | required  | PostgreSQL connection string                             |
| `FERRYQ_API_TOKEN`     | required by `serve` | API token, at least 16 characters              |
| `FERRYQ_ADDR`          | `:8080`   | API address                                              |
| `FERRYQ_ADMIN_ADDR`    | `:9090`   | `/metrics`, `/healthz` and `/readyz`. Keep it private    |
| `FERRYQ_QUEUE`         | `default` | Queue that `work` reads                                  |
| `FERRYQ_CONCURRENCY`   | `10`      | Jobs one worker runs at once                             |
| `FERRYQ_LEASE`         | `30s`     | How long a crashed worker can go unnoticed               |
| `FERRYQ_WEBHOOK_HOSTS` | none      | Hosts that `webhook` jobs may call, separated by commas  |

## Kubernetes

`deploy/k8s/base` holds the API and the workers. To run everything on a local
[kind](https://kind.sigs.k8s.io) cluster:

```sh
docker build --tag ferryq:dev .
kind create cluster
kind load docker-image ferryq:dev
kubectl apply -k deploy/k8s/local
```

## Limits

- Workers poll, so a job waits up to about one poll interval before it starts.
  `LISTEN`/`NOTIFY` would shorten that.
- Finished jobs stay in the table until you delete them.
- There are no recurring jobs or dependencies between jobs.

## Tests

Tests use a real PostgreSQL. Point them at an empty database:

```sh
export FERRYQ_TEST_DATABASE_URL=postgres://ferryq:ferryq@localhost:5432/ferryq_test
go test -race ./...
```
