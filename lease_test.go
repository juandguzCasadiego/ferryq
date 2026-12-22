package ferryq_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/juandguzCasadiego/ferryq"
)

// expire ends the lease of a job as if its worker had stopped responding.
func expire(t *testing.T, db ferryq.DB, id int64) {
	t.Helper()
	if _, err := db.Exec(context.Background(),
		`UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
}

func reap(t *testing.T, db ferryq.DB, wantRetried, wantBuried int) {
	t.Helper()
	retried, buried, err := ferryq.Reap(context.Background(), db, 100)
	if err != nil {
		t.Fatal(err)
	}
	if retried != wantRetried || buried != wantBuried {
		t.Fatalf("reaped %d to retry and %d dead, want %d and %d", retried, buried, wantRetried, wantBuried)
	}
}

// A slow worker must not be able to finish a job that was given to another one.
func TestStaleWorkerIsFencedOff(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	enqueue(t, pool, ferryq.NewJob{Kind: "k"})

	stale := claim(t, pool, 1)[0]
	expire(t, pool, stale.ID)
	reap(t, pool, 1, 0)
	current := claim(t, pool, 1)[0]
	if current.ID != stale.ID || current.Attempt != 2 {
		t.Fatalf("second claim: %+v", current)
	}

	for name, err := range map[string]error{
		"heartbeat": ferryq.Heartbeat(ctx, pool, stale, time.Minute),
		"complete":  ferryq.Complete(ctx, pool, stale),
		"fail":      ferryq.Fail(ctx, pool, stale, errors.New("late"), 0),
	} {
		if !errors.Is(err, ferryq.ErrLeaseLost) {
			t.Errorf("stale %s: want ErrLeaseLost, got %v", name, err)
		}
	}
	if err := ferryq.Complete(ctx, pool, current); err != nil {
		t.Errorf("current holder could not complete: %v", err)
	}
}

func TestHeartbeatKeepsTheLease(t *testing.T) {
	pool := setup(t)
	enqueue(t, pool, ferryq.NewJob{Kind: "k"})
	job := claim(t, pool, 1)[0]
	expire(t, pool, job.ID)
	if err := ferryq.Heartbeat(context.Background(), pool, job, time.Minute); err != nil {
		t.Fatal(err)
	}
	reap(t, pool, 0, 0)
}

func TestReapBuriesJobsOutOfAttempts(t *testing.T) {
	pool := setup(t)
	enqueue(t, pool, ferryq.NewJob{Kind: "k", MaxAttempts: 1})
	expire(t, pool, claim(t, pool, 1)[0].ID)
	reap(t, pool, 0, 1)
	reap(t, pool, 0, 0)
}
