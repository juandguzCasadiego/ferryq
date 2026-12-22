// Package ferryq is a distributed task queue backed by PostgreSQL.
//
// Delivery is at least once: a job runs again if its worker dies or loses its
// lease, so handlers must be idempotent.
package ferryq

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrLeaseLost means the job is no longer held by the caller: its lease ran
// out and another worker may have claimed it.
var ErrLeaseLost = errors.New("ferryq: lease lost")

type State string

const (
	Pending State = "pending"
	Running State = "running"
	Done    State = "done"
	Dead    State = "dead" // out of attempts, kept for inspection
)

// Job is one row of the jobs table.
type Job struct {
	ID             int64           `json:"id"`
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	State          State           `json:"state"`
	Priority       int16           `json:"priority"`
	RunAt          time.Time       `json:"run_at"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	LeasedBy       *string         `json:"leased_by,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	UniqueKey      *string         `json:"unique_key,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
}

// columns lists the fields of Job in declaration order, as RowToStructByPos needs.
const columns = `j.id, j.queue, j.kind, j.payload, j.state, j.priority, j.run_at,
	j.attempt, j.max_attempts, j.leased_by, j.lease_expires_at, j.unique_key,
	j.last_error, j.created_at, j.finished_at`

// DB is implemented by *pgxpool.Pool, *pgx.Conn and pgx.Tx.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// NewJob describes a job to enqueue. Only Kind is required.
type NewJob struct {
	Queue       string // "default" if empty
	Kind        string
	Payload     any           // encoded as JSON
	Priority    int16         // higher runs first
	Delay       time.Duration // wait before the first attempt
	MaxAttempts int           // 5 if zero
	// UniqueKey makes Enqueue return the existing job while one with the same
	// queue and key is still pending or running.
	UniqueKey string
}

// Enqueue stores a job. Pass a pgx.Tx as db to make the job visible only if
// the rest of that transaction commits. created is false when UniqueKey
// matched a job that is still active.
func Enqueue(ctx context.Context, db DB, n NewJob) (id int64, created bool, err error) {
	if n.Kind == "" {
		return 0, false, errors.New("ferryq: job kind is required")
	}
	payload := []byte("{}")
	if n.Payload != nil {
		if payload, err = json.Marshal(n.Payload); err != nil {
			return 0, false, fmt.Errorf("ferryq: encode payload: %w", err)
		}
	}
	// The no-op update makes RETURNING give back the existing row on a
	// conflict. xmax is zero only for a row this statement inserted.
	err = db.QueryRow(ctx, `
		INSERT INTO jobs (queue, kind, payload, priority, run_at, max_attempts, unique_key)
		VALUES ($1, $2, $3, $4, now() + $5::interval, $6, NULLIF($7, ''))
		ON CONFLICT (queue, unique_key)
			WHERE unique_key IS NOT NULL AND state IN ('pending', 'running')
			DO UPDATE SET unique_key = EXCLUDED.unique_key
		RETURNING id, xmax = 0`,
		cmp.Or(n.Queue, "default"), n.Kind, payload, n.Priority, n.Delay,
		cmp.Or(n.MaxAttempts, 5), n.UniqueKey,
	).Scan(&id, &created)
	if err != nil {
		return 0, false, fmt.Errorf("ferryq: enqueue: %w", err)
	}
	return id, created, nil
}

// Claim leases up to limit due jobs to worker. SKIP LOCKED lets many workers
// claim at once without waiting for each other or taking the same job.
func Claim(ctx context.Context, db DB, queue, worker string, limit int, lease time.Duration) ([]Job, error) {
	rows, err := db.Query(ctx, `
		WITH due AS MATERIALIZED (
			SELECT id FROM jobs
			WHERE queue = $1 AND state = 'pending' AND run_at <= now()
			ORDER BY priority DESC, run_at, id
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET state = 'running', attempt = attempt + 1, leased_by = $3,
		    lease_expires_at = now() + $4::interval
		FROM due WHERE j.id = due.id
		RETURNING `+columns, queue, limit, worker, lease)
	if err != nil {
		return nil, fmt.Errorf("ferryq: claim: %w", err)
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Job])
	if err != nil {
		return nil, fmt.Errorf("ferryq: claim: %w", err)
	}
	// UPDATE does not promise to return rows in the order of the CTE.
	slices.SortFunc(jobs, func(a, b Job) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), a.RunAt.Compare(b.RunAt), cmp.Compare(a.ID, b.ID))
	})
	return jobs, nil
}

// Complete marks a claimed job as done.
func Complete(ctx context.Context, db DB, job Job) error {
	tag, err := db.Exec(ctx, `
		UPDATE jobs SET state = 'done', finished_at = now(), last_error = NULL,
			leased_by = NULL, lease_expires_at = NULL
		WHERE id = $1 AND attempt = $2 AND state = 'running'`, job.ID, job.Attempt)
	return leaseResult("complete", tag, err)
}

// Fail records an error. The job goes back to pending after retryIn, or to
// dead if that was its last attempt.
func Fail(ctx context.Context, db DB, job Job, cause error, retryIn time.Duration) error {
	tag, err := db.Exec(ctx, `
		UPDATE jobs SET
			state = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'pending' END,
			finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
			run_at = CASE WHEN attempt >= max_attempts THEN run_at ELSE now() + $4::interval END,
			last_error = $3, leased_by = NULL, lease_expires_at = NULL
		WHERE id = $1 AND attempt = $2 AND state = 'running'`,
		job.ID, job.Attempt, cause.Error(), retryIn)
	return leaseResult("fail", tag, err)
}

func leaseResult(op string, tag pgconn.CommandTag, err error) error {
	if err != nil {
		return fmt.Errorf("ferryq: %s: %w", op, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}
