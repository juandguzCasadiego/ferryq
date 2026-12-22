# Benchmarks

Measured on 22 December 2026 with `cmd/ferryq-bench`, on a virtual machine
with 2 vCPUs (Intel Xeon, 2.1 GHz) and 8 GB of RAM. PostgreSQL 16.16 had its
default settings (`fsync` and `synchronous_commit` on) and shared those 2 CPUs
with the workers. Each figure is the median of three runs.

These numbers compare settings on one small machine. They are not a limit for
other hardware.

## Throughput

Workers drain 50,000 jobs that do nothing, so this is the cost of the queue
alone: one claim per batch and one update per job. Each worker runs 10 jobs at
once.

| Workers | Jobs per second |
| ------: | --------------: |
|       1 |           3,251 |
|       2 |           3,798 |
|       4 |           4,458 |
|       8 |           4,572 |

Going from 4 to 8 workers adds little on this machine. Jobs that do real work
leave the database more room.

```sh
go run ./cmd/ferryq-bench -workers 4 -jobs 50000
```

## Latency

Time from when a job is due to be sent until its handler starts, with 4
workers and 200 jobs per second for 20 seconds.

| Poll interval |     p50 |      p95 |      p99 |
| ------------: | ------: | -------: | -------: |
|        500 ms | 83.9 ms | 272.5 ms | 347.8 ms |
|         50 ms | 10.1 ms |  29.9 ms |  38.8 ms |

Polling dominates: a job waits until some worker looks at the queue. A shorter
interval lowers the wait and costs more queries while the queue is empty.

```sh
go run ./cmd/ferryq-bench -rate 200 -duration 20s -poll 50ms
```

## What these tests found

- **Synchronized polling.** Workers started together also polled together, so
  four of them noticed a new job no sooner than one would. The p50 at a 500 ms
  interval was 256 ms. Making each wait random brought it down to 84 ms.
- **Slow shutdown.** An occasional 15 second pause in the tests came from
  cancelling queries in flight. The same bug could leave claimed jobs idle
  until their lease ran out. `TestShutdownLeavesNoJobBehind` covers it.
