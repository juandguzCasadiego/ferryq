package ferryq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler does the work of one job. Returning an error, or panicking,
// schedules a retry. The context is cancelled if the lease is lost.
type Handler func(ctx context.Context, job Job) error

// Worker claims jobs from one queue and runs them. Set the fields before
// calling Run and do not change them afterwards.
type Worker struct {
	Pool     *pgxpool.Pool
	ID       string // must be unique among running workers
	Queue    string
	Handlers map[string]Handler // by job kind

	Concurrency  int           // jobs run at the same time
	Lease        time.Duration // how long a crash can go unnoticed
	PollInterval time.Duration // wait after finding the queue empty
	BackoffBase  time.Duration
	BackoffLimit time.Duration
	// DrainTimeout is how long running jobs get to finish on shutdown before
	// their contexts are cancelled.
	DrainTimeout time.Duration
	Logger       *slog.Logger
}

// NewWorker returns a Worker with default settings and no handlers.
func NewWorker(pool *pgxpool.Pool, id string) *Worker {
	return &Worker{
		Pool:         pool,
		ID:           id,
		Queue:        "default",
		Handlers:     map[string]Handler{},
		Concurrency:  10,
		Lease:        30 * time.Second,
		PollInterval: 500 * time.Millisecond,
		BackoffBase:  time.Second,
		BackoffLimit: 10 * time.Minute,
		DrainTimeout: 20 * time.Second,
		Logger:       slog.Default(),
	}
}

const (
	reapBatch    = 100
	writeTimeout = 10 * time.Second
)

// Run works until ctx is cancelled, then stops claiming and waits for the
// jobs in progress.
func (w *Worker) Run(ctx context.Context) {
	// Jobs outlive ctx so that they can finish during shutdown.
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	var background, jobs sync.WaitGroup
	background.Go(func() { w.reapLoop(ctx) })

	slots := make(chan struct{}, w.Concurrency)
	for ctx.Err() == nil {
		n := takeSlots(ctx, slots)
		claimed, err := Claim(ctx, w.Pool, w.Queue, w.ID, n, w.Lease)
		if err != nil && ctx.Err() == nil {
			w.Logger.Error("claim failed", "error", err)
		}
		for range n - len(claimed) {
			<-slots
		}
		for _, job := range claimed {
			jobs.Go(func() {
				defer func() { <-slots }()
				w.process(jobCtx, job)
			})
		}
		if len(claimed) == 0 {
			sleep(ctx, w.PollInterval)
		}
	}

	timer := time.AfterFunc(w.DrainTimeout, func() {
		w.Logger.Warn("drain timeout reached, cancelling running jobs")
		cancelJobs()
	})
	jobs.Wait()
	timer.Stop()
	background.Wait()
}

// takeSlots waits for one free slot, then takes any others that are free.
func takeSlots(ctx context.Context, slots chan struct{}) int {
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return 0
	}
	for n := 1; ; n++ {
		select {
		case slots <- struct{}{}:
		default:
			return n
		}
	}
}

func (w *Worker) process(ctx context.Context, job Job) {
	log := w.Logger.With("job", job.ID, "kind", job.Kind, "attempt", job.Attempt)

	runCtx, cancel := context.WithCancelCause(ctx)
	var heartbeat sync.WaitGroup
	heartbeat.Go(func() { w.heartbeatLoop(runCtx, cancel, job, log) })
	err := w.call(runCtx, job, log)
	lost := errors.Is(context.Cause(runCtx), ErrLeaseLost)
	cancel(nil)
	heartbeat.Wait()

	if lost {
		log.Warn("lease lost, result discarded")
		return
	}
	// The outcome is saved even when ctx was cancelled by a shutdown.
	saveCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer stop()
	if err == nil {
		err = Complete(saveCtx, w.Pool, job)
	} else {
		log.Warn("job failed", "error", err)
		err = Fail(saveCtx, w.Pool, job, err, Backoff(job.Attempt, w.BackoffBase, w.BackoffLimit))
	}
	if err != nil {
		// Nothing else to do: the lease will expire and the job will run again.
		log.Error("could not save the result", "error", err)
	}
}

func (w *Worker) call(ctx context.Context, job Job, log *slog.Logger) (err error) {
	handler, ok := w.Handlers[job.Kind]
	if !ok {
		return fmt.Errorf("no handler for kind %q", job.Kind)
	}
	defer func() {
		if p := recover(); p != nil {
			log.Error("handler panicked", "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return handler(ctx, job)
}

// heartbeatLoop keeps the lease alive, and cancels the job once the lease is
// lost or could not be renewed in time.
func (w *Worker) heartbeatLoop(ctx context.Context, cancel context.CancelCauseFunc, job Job, log *slog.Logger) {
	renewed := time.Now()
	for sleep(ctx, w.Lease/3) {
		err := Heartbeat(ctx, w.Pool, job, w.Lease)
		switch {
		case err == nil:
			renewed = time.Now()
		case errors.Is(err, ErrLeaseLost) || time.Since(renewed) >= w.Lease:
			cancel(ErrLeaseLost)
			return
		case ctx.Err() == nil:
			log.Warn("heartbeat failed", "error", err)
		}
	}
}

func (w *Worker) reapLoop(ctx context.Context) {
	for sleep(ctx, w.Lease/2) {
		retried, buried, err := Reap(ctx, w.Pool, reapBatch)
		if err != nil {
			if ctx.Err() == nil {
				w.Logger.Error("reap failed", "error", err)
			}
			continue
		}
		if retried+buried > 0 {
			w.Logger.Info("recovered expired leases", "retried", retried, "dead", buried)
		}
	}
}

// sleep waits for d and reports whether ctx is still active.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}
