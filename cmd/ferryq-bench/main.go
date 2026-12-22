// Command ferryq-bench measures throughput and latency against a real
// database. Workers run in this process and each has its own connection pool,
// as separate worker processes would.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/juandguzCasadiego/ferryq"
	"github.com/juandguzCasadiego/ferryq/internal/migrate"
)

type options struct {
	jobs, workers, concurrency, rate int
	poll, duration                   time.Duration
	queue                            string
}

func main() {
	var o options
	flag.IntVar(&o.jobs, "jobs", 20000, "jobs to drain in the throughput test")
	flag.IntVar(&o.workers, "workers", 4, "number of workers")
	flag.IntVar(&o.concurrency, "concurrency", 10, "jobs each worker runs at once")
	flag.IntVar(&o.rate, "rate", 0, "jobs per second; if set, measure latency instead of throughput")
	flag.DurationVar(&o.duration, "duration", 20*time.Second, "length of the latency test")
	flag.DurationVar(&o.poll, "poll", 500*time.Millisecond, "worker poll interval")
	flag.Parse()
	o.queue = fmt.Sprintf("bench-%d", time.Now().UnixNano())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, o); err != nil {
		fmt.Fprintln(os.Stderr, "ferryq-bench:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, o options) (err error) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is required")
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := migrate.Up(ctx, pool); err != nil {
		return err
	}
	defer func() {
		_, cleanupErr := pool.Exec(context.WithoutCancel(ctx), `DELETE FROM jobs WHERE queue = $1`, o.queue)
		err = errors.Join(err, cleanupErr)
	}()
	if o.rate > 0 {
		return latency(ctx, pool, url, o)
	}
	return throughput(ctx, pool, url, o)
}

// startWorkers runs the workers until the returned function is called.
func startWorkers(ctx context.Context, url string, o options, h ferryq.Handler, observe func(ferryq.Outcome)) (stop func(), err error) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	stop = func() {
		cancel()
		wg.Wait()
	}
	for i := range o.workers {
		pool, err := pgxpool.New(ctx, url)
		if err != nil {
			stop()
			return nil, err
		}
		w := ferryq.NewWorker(pool, fmt.Sprintf("%s-%d", o.queue, i))
		w.Queue = o.queue
		w.Concurrency = o.concurrency
		w.PollInterval = o.poll
		w.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
		w.Handlers["noop"] = h
		w.Observe = func(_ ferryq.Job, outcome ferryq.Outcome, _ time.Duration) { observe(outcome) }
		wg.Go(func() {
			defer pool.Close()
			w.Run(ctx)
		})
	}
	return stop, nil
}

// throughput measures how fast the workers empty a full queue of jobs that do
// nothing, which leaves only the cost of the queue itself.
func throughput(ctx context.Context, pool *pgxpool.Pool, url string, o options) error {
	if _, err := pool.Exec(ctx, `INSERT INTO jobs (queue, kind)
		SELECT $1, 'noop' FROM generate_series(1, $2::int)`, o.queue, o.jobs); err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, `ANALYZE jobs`); err != nil {
		return err
	}
	var finished, failed atomic.Int64
	done := make(chan struct{})
	start := time.Now()
	stop, err := startWorkers(ctx, url, o,
		func(context.Context, ferryq.Job) error { return nil },
		func(outcome ferryq.Outcome) {
			if outcome != ferryq.Succeeded {
				failed.Add(1)
			}
			if finished.Add(1) == int64(o.jobs) {
				close(done)
			}
		})
	if err != nil {
		return err
	}
	defer stop()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	elapsed := time.Since(start)
	if n := failed.Load(); n > 0 {
		return fmt.Errorf("%d attempts did not succeed", n)
	}
	fmt.Printf("workers=%d concurrency=%d jobs=%d time=%s throughput=%.0f jobs/s\n",
		o.workers, o.concurrency, o.jobs, elapsed.Round(time.Millisecond), float64(o.jobs)/elapsed.Seconds())
	return nil
}

// latency enqueues jobs at a steady rate and measures the time from just
// before each one is enqueued until its handler starts.
func latency(ctx context.Context, pool *pgxpool.Pool, url string, o options) error {
	total := int(o.duration.Seconds() * float64(o.rate))
	var mu sync.Mutex
	waits := make([]time.Duration, 0, total)
	var finished atomic.Int64
	done := make(chan struct{})
	stop, err := startWorkers(ctx, url, o,
		func(_ context.Context, job ferryq.Job) error {
			now := time.Now()
			var sent int64
			if _, err := fmt.Sscan(string(job.Payload), &sent); err != nil {
				return err
			}
			mu.Lock()
			waits = append(waits, now.Sub(time.Unix(0, sent)))
			mu.Unlock()
			return nil
		},
		func(ferryq.Outcome) {
			if finished.Add(1) == int64(total) {
				close(done)
			}
		})
	if err != nil {
		return err
	}
	defer stop()

	// Each job has a fixed due time and its wait counts from there. Otherwise
	// a slow database would delay the sender and hide its own latency.
	begin := time.Now()
	due := make(chan time.Time, total)
	for i := range total {
		due <- begin.Add(time.Duration(i) * time.Second / time.Duration(o.rate))
	}
	close(due)
	senders := make(chan error, 8)
	for range cap(senders) {
		go func() {
			for at := range due {
				time.Sleep(time.Until(at))
				if _, _, err := ferryq.Enqueue(ctx, pool, ferryq.NewJob{Queue: o.queue, Kind: "noop", Payload: at.UnixNano()}); err != nil {
					senders <- err
					return
				}
			}
			senders <- nil
		}()
	}
	for range cap(senders) {
		if err := <-senders; err != nil {
			return err
		}
	}
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	slices.Sort(waits)
	at := func(p float64) time.Duration {
		return waits[int(p*float64(len(waits)-1))].Round(100 * time.Microsecond)
	}
	fmt.Printf("workers=%d concurrency=%d rate=%d/s poll=%s jobs=%d p50=%s p95=%s p99=%s max=%s\n",
		o.workers, o.concurrency, o.rate, o.poll, len(waits), at(.5), at(.95), at(.99), at(1))
	return nil
}
