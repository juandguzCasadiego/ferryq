package ferryq

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	ErrNotFound = errors.New("ferryq: job not found")
	// ErrNotDead means only dead jobs can be requeued.
	ErrNotDead = errors.New("ferryq: job is not dead")
	// ErrDuplicate means another active job already has the same unique key.
	ErrDuplicate = errors.New("ferryq: unique key is in use")
)

const uniqueViolation = "23505"

// Get returns one job.
func Get(ctx context.Context, db DB, id int64) (Job, error) {
	rows, err := db.Query(ctx, `SELECT `+columns+` FROM jobs j WHERE id = $1`, id)
	if err != nil {
		return Job{}, fmt.Errorf("ferryq: get: %w", err)
	}
	job, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Job])
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("ferryq: get: %w", err)
	}
	return job, nil
}

// Filter selects jobs for List. Empty fields match everything.
type Filter struct {
	Queue  string
	State  State
	Before int64 // only ids below this one, to fetch the next page
	Limit  int
}

// List returns jobs from newest to oldest.
func List(ctx context.Context, db DB, f Filter) ([]Job, error) {
	rows, err := db.Query(ctx, `SELECT `+columns+` FROM jobs j
		WHERE ($1 = '' OR queue = $1) AND ($2 = '' OR state = $2) AND ($3 = 0 OR id < $3)
		ORDER BY id DESC LIMIT $4`, f.Queue, string(f.State), f.Before, f.Limit)
	if err != nil {
		return nil, fmt.Errorf("ferryq: list: %w", err)
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Job])
	if err != nil {
		return nil, fmt.Errorf("ferryq: list: %w", err)
	}
	return jobs, nil
}

// Requeue gives a dead job more attempts. The attempt counter is not reset,
// because a worker still holding an old attempt number could then pass for
// the current one.
func Requeue(ctx context.Context, db DB, id int64, attempts int) error {
	tag, err := db.Exec(ctx, `
		UPDATE jobs SET state = 'pending', run_at = now(), finished_at = NULL,
			max_attempts = attempt + $2
		WHERE id = $1 AND state = 'dead'`, id, attempts)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == uniqueViolation {
		return ErrDuplicate
	}
	if err != nil {
		return fmt.Errorf("ferryq: requeue: %w", err)
	}
	if tag.RowsAffected() == 0 {
		if _, err := Get(ctx, db, id); err != nil {
			return err
		}
		return ErrNotDead
	}
	return nil
}
