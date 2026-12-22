package ferryq_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/juandguzCasadiego/ferryq"
)

func newWorker(pool *pgxpool.Pool, id string, h ferryq.Handler) *ferryq.Worker {
	w := ferryq.NewWorker(pool, id)
	w.Handlers["k"] = h
	w.PollInterval = 5 * time.Millisecond
	w.BackoffBase = time.Millisecond
	w.Logger = slog.New(slog.DiscardHandler)
	return w
}

// start runs w and returns a function that stops it and waits for it.
func start(t *testing.T, w *ferryq.Worker) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.Run(ctx)
		close(done)
	}()
	stop = func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return stop
}

func jobState(t *testing.T, db ferryq.DB, id int64) (state ferryq.State, attempt int, lastErr string) {
	t.Helper()
	if err := db.QueryRow(context.Background(),
		`SELECT state, attempt, coalesce(last_error, '') FROM jobs WHERE id = $1`, id,
	).Scan(&state, &attempt, &lastErr); err != nil {
		t.Fatal(err)
	}
	return state, attempt, lastErr
}

func waitForState(t *testing.T, db ferryq.DB, id int64, want ferryq.State) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		state, attempt, lastErr := jobState(t, db, id)
		if state == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %d is %s after %d attempts (%s), want %s", id, state, attempt, lastErr, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestWorkerRetriesUntilSuccess(t *testing.T) {
	pool := setup(t)
	id := enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	w := newWorker(pool, "w1", func(_ context.Context, job ferryq.Job) error {
		if job.Attempt < 3 {
			return errors.New("not yet")
		}
		return nil
	})
	var outcomes []ferryq.Outcome
	w.Observe = func(_ ferryq.Job, o ferryq.Outcome, _ time.Duration) { outcomes = append(outcomes, o) }
	stop := start(t, w)
	waitForState(t, pool, id, ferryq.Done)
	stop()
	if want := []ferryq.Outcome{ferryq.Retried, ferryq.Retried, ferryq.Succeeded}; !slices.Equal(outcomes, want) {
		t.Errorf("outcomes %v, want %v", outcomes, want)
	}
	if _, attempt, _ := jobState(t, pool, id); attempt != 3 {
		t.Errorf("finished on attempt %d, want 3", attempt)
	}
}

func TestWorkerSurvivesPanicsAndUnknownKinds(t *testing.T) {
	pool := setup(t)
	panics := enqueue(t, pool, ferryq.NewJob{Kind: "k", MaxAttempts: 1})
	unknown := enqueue(t, pool, ferryq.NewJob{Kind: "nope", MaxAttempts: 1})
	start(t, newWorker(pool, "w1", func(context.Context, ferryq.Job) error { panic("oops") }))

	waitForState(t, pool, panics, ferryq.Dead)
	waitForState(t, pool, unknown, ferryq.Dead)
	if _, _, msg := jobState(t, pool, panics); msg != "panic: oops" {
		t.Errorf("last_error = %q", msg)
	}
	if _, _, msg := jobState(t, pool, unknown); !strings.Contains(msg, "no handler") {
		t.Errorf("last_error = %q", msg)
	}
}

func TestWorkerRespectsConcurrency(t *testing.T) {
	pool := setup(t)
	var last int64
	for range 30 {
		last = enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	}
	var running, peak atomic.Int32
	w := newWorker(pool, "w1", func(context.Context, ferryq.Job) error {
		n := running.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(10 * time.Millisecond)
		running.Add(-1)
		return nil
	})
	w.Concurrency = 3
	start(t, w)
	waitForState(t, pool, last, ferryq.Done)
	if got := peak.Load(); got != 3 {
		t.Errorf("peak concurrency %d, want 3", got)
	}
}

func TestLongJobKeepsItsLease(t *testing.T) {
	pool := setup(t)
	id := enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	w := newWorker(pool, "w1", func(ctx context.Context, _ ferryq.Job) error {
		select {
		case <-time.After(1500 * time.Millisecond): // three leases long
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	w.Lease = 500 * time.Millisecond
	start(t, w)
	waitForState(t, pool, id, ferryq.Done)
	if _, attempt, _ := jobState(t, pool, id); attempt != 1 {
		t.Errorf("job ran %d times, want 1", attempt)
	}
}

func TestLosingTheLeaseCancelsTheHandler(t *testing.T) {
	pool := setup(t)
	id := enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	started, cancelled := make(chan struct{}), make(chan struct{})
	w := newWorker(pool, "w1", func(ctx context.Context, job ferryq.Job) error {
		if job.Attempt > 1 {
			return nil
		}
		close(started)
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	})
	w.Lease = 300 * time.Millisecond
	start(t, w)

	<-started
	if _, err := pool.Exec(context.Background(), `UPDATE jobs
		SET state = 'pending', leased_by = NULL, lease_expires_at = NULL WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not cancelled")
	}
	waitForState(t, pool, id, ferryq.Done)
}

func TestShutdownWaitsForRunningJobs(t *testing.T) {
	pool := setup(t)
	id := enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	started := make(chan struct{})
	stop := start(t, newWorker(pool, "w1", func(ctx context.Context, _ ferryq.Job) error {
		close(started)
		time.Sleep(200 * time.Millisecond)
		return ctx.Err()
	}))
	<-started
	stop()
	if state, _, msg := jobState(t, pool, id); state != ferryq.Done {
		t.Errorf("job is %s after shutdown (%s), want done", state, msg)
	}
}

func TestDrainTimeoutReturnsJobToTheQueue(t *testing.T) {
	pool := setup(t)
	id := enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	started := make(chan struct{})
	w := newWorker(pool, "w1", func(ctx context.Context, _ ferryq.Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	w.DrainTimeout = 50 * time.Millisecond
	stop := start(t, w)
	<-started
	stop()
	if state, _, _ := jobState(t, pool, id); state != ferryq.Pending {
		t.Errorf("job is %s after a forced shutdown, want pending", state)
	}
}

// Cancelling a claim in flight could leave a job leased to a worker that is
// gone, and could hold up pool.Close for 15 seconds.
func TestShutdownLeavesNoJobBehind(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO jobs (kind) SELECT 'k' FROM generate_series(1, 20000)`); err != nil {
		t.Fatal(err)
	}
	for i := range 60 {
		stop := start(t, newWorker(pool, "w1", func(context.Context, ferryq.Job) error { return nil }))
		time.Sleep(time.Duration(i%12) * time.Millisecond)
		stop()
		var running int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE state = 'running'`).Scan(&running); err != nil {
			t.Fatal(err)
		}
		if running > 0 {
			t.Fatalf("shutdown %d left %d jobs running", i, running)
		}
	}
	if n := pool.Stat().NewConnsCount(); n > int64(pool.Config().MaxConns) {
		t.Errorf("opened %d connections: shutdown is breaking them", n)
	}
}
