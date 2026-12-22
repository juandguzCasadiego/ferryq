package ferryq_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/juandguzCasadiego/ferryq"
	"github.com/juandguzCasadiego/ferryq/internal/migrate"
	"github.com/juandguzCasadiego/ferryq/internal/testdb"
)

func setup(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool := testdb.New(t)
	if err := migrate.Up(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return pool
}

func enqueue(t testing.TB, db ferryq.DB, n ferryq.NewJob) int64 {
	t.Helper()
	id, _, err := ferryq.Enqueue(context.Background(), db, n)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func claim(t testing.TB, db ferryq.DB, limit int) []ferryq.Job {
	t.Helper()
	jobs, err := ferryq.Claim(context.Background(), db, "default", "w1", limit, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func TestClaimOrder(t *testing.T) {
	pool := setup(t)
	low := enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	high := enqueue(t, pool, ferryq.NewJob{Kind: "k", Priority: 10})
	enqueue(t, pool, ferryq.NewJob{Kind: "k", Priority: 99, Delay: time.Hour})
	enqueue(t, pool, ferryq.NewJob{Kind: "k", Queue: "other"})

	jobs := claim(t, pool, 10)
	if len(jobs) != 2 || jobs[0].ID != high || jobs[1].ID != low {
		t.Fatalf("want jobs %d then %d, got %+v", high, low, jobs)
	}
	if jobs[0].State != ferryq.Running || jobs[0].Attempt != 1 {
		t.Errorf("claimed job: state %s, attempt %d", jobs[0].State, jobs[0].Attempt)
	}
}

func TestConcurrentClaimsNeverShareAJob(t *testing.T) {
	pool := setup(t)
	const total = 500
	for i := range total {
		enqueue(t, pool, ferryq.NewJob{Kind: "k", Payload: i})
	}

	var mu sync.Mutex
	seen := map[int64]string{}
	var wg sync.WaitGroup
	for w := range 8 {
		name := fmt.Sprintf("w%d", w)
		wg.Go(func() {
			for {
				jobs, err := ferryq.Claim(context.Background(), pool, "default", name, 7, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					if other, dup := seen[j.ID]; dup {
						t.Errorf("job %d claimed by %s and %s", j.ID, other, name)
					}
					seen[j.ID] = name
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(seen) != total {
		t.Errorf("claimed %d of %d jobs", len(seen), total)
	}
}

func TestFailRetriesThenBuries(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	id := enqueue(t, pool, ferryq.NewJob{Kind: "k", MaxAttempts: 2})

	for attempt := 1; attempt <= 2; attempt++ {
		jobs := claim(t, pool, 1)
		if len(jobs) != 1 || jobs[0].Attempt != attempt {
			t.Fatalf("attempt %d: got %+v", attempt, jobs)
		}
		if err := ferryq.Fail(ctx, pool, jobs[0], errors.New("boom"), 0); err != nil {
			t.Fatal(err)
		}
	}
	if jobs := claim(t, pool, 1); len(jobs) != 0 {
		t.Fatal("a dead job was claimed")
	}
	var state, lastErr string
	if err := pool.QueryRow(ctx, `SELECT state, last_error FROM jobs WHERE id = $1`, id).Scan(&state, &lastErr); err != nil {
		t.Fatal(err)
	}
	if state != "dead" || lastErr != "boom" {
		t.Errorf("state %q, last_error %q", state, lastErr)
	}
}

func TestFailWaitsBeforeRetry(t *testing.T) {
	pool := setup(t)
	enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	if err := ferryq.Fail(context.Background(), pool, claim(t, pool, 1)[0], errors.New("boom"), time.Hour); err != nil {
		t.Fatal(err)
	}
	if jobs := claim(t, pool, 1); len(jobs) != 0 {
		t.Error("job was claimed before its retry time")
	}
}

func TestCompleteTwiceReportsLeaseLost(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	job := claim(t, pool, 1)[0]
	if err := ferryq.Complete(ctx, pool, job); err != nil {
		t.Fatal(err)
	}
	if err := ferryq.Complete(ctx, pool, job); !errors.Is(err, ferryq.ErrLeaseLost) {
		t.Errorf("want ErrLeaseLost, got %v", err)
	}
}

func TestUniqueKey(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	n := ferryq.NewJob{Kind: "k", UniqueKey: "invoice-1"}
	first := enqueue(t, pool, n)

	again, created, err := ferryq.Enqueue(ctx, pool, n)
	if err != nil || created || again != first {
		t.Fatalf("got id %d, created %v, err %v; want the existing job %d", again, created, err, first)
	}
	if err := ferryq.Complete(ctx, pool, claim(t, pool, 1)[0]); err != nil {
		t.Fatal(err)
	}
	if _, created, err = ferryq.Enqueue(ctx, pool, n); err != nil || !created {
		t.Errorf("key should be free after the job finished: created %v, err %v", created, err)
	}
}

func TestEnqueueFollowsTheCallersTransaction(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	enqueue(t, tx, ferryq.NewJob{Kind: "k"})
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if jobs := claim(t, pool, 1); len(jobs) != 0 {
		t.Error("job survived a rolled back transaction")
	}
}

func TestBackoffStaysInRange(t *testing.T) {
	for attempt, ceiling := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 50: time.Minute,
	} {
		for range 100 {
			d := ferryq.Backoff(attempt, time.Second, time.Minute)
			if d < ceiling/2 || d > ceiling {
				t.Fatalf("attempt %d: %v is outside [%v, %v]", attempt, d, ceiling/2, ceiling)
			}
		}
	}
}
