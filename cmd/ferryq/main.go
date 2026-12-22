// Command ferryq runs the queue: its API, its workers and its migrations.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/juandguzCasadiego/ferryq"
	"github.com/juandguzCasadiego/ferryq/internal/api"
	"github.com/juandguzCasadiego/ferryq/internal/handlers"
	"github.com/juandguzCasadiego/ferryq/internal/metrics"
	"github.com/juandguzCasadiego/ferryq/internal/migrate"
)

const usage = `usage: ferryq <command>

  migrate   create or update the database tables
  serve     run the HTTP API
  work      run a worker

Settings are read from the environment. See the README.`

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1]); err != nil {
		slog.Error("ferryq stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, command string) error {
	commands := map[string]func(context.Context, config, *pgxpool.Pool) error{
		"migrate": func(ctx context.Context, _ config, pool *pgxpool.Pool) error { return migrate.Up(ctx, pool) },
		"serve":   serve,
		"work":    work,
	}
	cmd, ok := commands[command]
	if !ok {
		return fmt.Errorf("unknown command %q\n%s", command, usage)
	}
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, cfg.databaseURL)
	if err != nil {
		return fmt.Errorf("connect to the database: %w", err)
	}
	defer pool.Close()
	return cmd(ctx, cfg, pool)
}

func serve(ctx context.Context, cfg config, pool *pgxpool.Pool) error {
	if len(cfg.apiToken) < 16 {
		return errors.New("FERRYQ_API_TOKEN must have at least 16 characters")
	}
	return serveHTTP(ctx,
		newServer(cfg.addr, api.New(pool, cfg.apiToken, slog.Default())),
		// Only the API reports queue depth. If every worker did, the same
		// number would show up once per replica.
		newServer(cfg.adminAddr, adminHandler(pool, metrics.QueueDepth(pool))),
	)
}

func work(ctx context.Context, cfg config, pool *pgxpool.Pool) error {
	w := ferryq.NewWorker(pool, workerID())
	w.Queue = cfg.queue
	w.Concurrency = cfg.concurrency
	w.Lease = cfg.lease
	w.Handlers["sleep"] = handlers.Sleep
	w.Handlers["webhook"] = handlers.Webhook(cfg.webhookHosts)
	recorder := metrics.NewRecorder(slices.Collect(maps.Keys(w.Handlers)))
	w.Observe = recorder.Observe

	// The admin server stays up while jobs drain, and either one failing
	// stops the other.
	workCtx, stopWork := context.WithCancel(ctx)
	defer stopWork()
	adminCtx, stopAdmin := context.WithCancel(context.WithoutCancel(ctx))
	defer stopAdmin()
	adminDone := make(chan error, 1)
	go func() {
		adminDone <- serveHTTP(adminCtx, newServer(cfg.adminAddr, adminHandler(pool, recorder)))
		stopWork()
	}()

	slog.Info("worker started", "id", w.ID, "queue", w.Queue, "concurrency", w.Concurrency)
	w.Run(workCtx)
	slog.Info("worker stopped", "id", w.ID)
	stopAdmin()
	return <-adminDone
}
