package ferryq

import (
	"context"
	"fmt"
	"time"
)

// Heartbeat extends the lease of a job that is still being worked on. It
// returns ErrLeaseLost once the job has been taken back.
func Heartbeat(ctx context.Context, db DB, job Job, lease time.Duration) error {
	tag, err := db.Exec(ctx, `
		UPDATE jobs SET lease_expires_at = now() + $3::interval
		WHERE id = $1 AND attempt = $2 AND state = 'running'`, job.ID, job.Attempt, lease)
	return leaseResult("heartbeat", tag, err)
}

// Reap takes back up to limit jobs whose lease ran out, usually because their
// worker crashed. The lost attempt counts, so a job that keeps killing its
// worker ends up dead instead of looping forever. Any number of processes may
// call Reap at the same time.
func Reap(ctx context.Context, db DB, limit int) (retried, buried int, err error) {
	err = db.QueryRow(ctx, `
		WITH expired AS MATERIALIZED (
			SELECT id FROM jobs
			WHERE state = 'running' AND lease_expires_at < now()
			ORDER BY lease_expires_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		), reaped AS (
			UPDATE jobs j SET
				state = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'pending' END,
				finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
				last_error = 'lease expired on worker ' || leased_by,
				leased_by = NULL, lease_expires_at = NULL
			FROM expired WHERE j.id = expired.id
			RETURNING j.state
		)
		SELECT count(*) FILTER (WHERE state = 'pending'),
		       count(*) FILTER (WHERE state = 'dead') FROM reaped`, limit,
	).Scan(&retried, &buried)
	if err != nil {
		return 0, 0, fmt.Errorf("ferryq: reap: %w", err)
	}
	return retried, buried, nil
}
