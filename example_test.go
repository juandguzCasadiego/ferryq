package ferryq_test

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/juandguzCasadiego/ferryq"
)

// The job is stored only if the order is: both are in one transaction.
func ExampleEnqueue() {
	placeOrder := func(ctx context.Context, pool *pgxpool.Pool, orderID int64) error {
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO orders (id) VALUES ($1)`, orderID); err != nil {
				return err
			}
			_, _, err := ferryq.Enqueue(ctx, tx, ferryq.NewJob{Kind: "receipt", Payload: orderID})
			return err
		})
	}
	_ = placeOrder
}

func ExampleWorker() {
	runWorker := func(ctx context.Context, pool *pgxpool.Pool) {
		w := ferryq.NewWorker(pool, "worker-1")
		w.Handlers["receipt"] = func(ctx context.Context, job ferryq.Job) error {
			var orderID int64
			if err := json.Unmarshal(job.Payload, &orderID); err != nil {
				return err
			}
			// Send the receipt. An error here schedules a retry.
			return nil
		}
		w.Run(ctx) // returns once ctx is cancelled and running jobs finish
	}
	_ = runWorker
}
