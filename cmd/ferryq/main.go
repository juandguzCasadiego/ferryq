// Command ferryq runs the queue: its API, its workers and its migrations.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/juandguzCasadiego/ferryq"
	"github.com/juandguzCasadiego/ferryq/internal/api"
	"github.com/juandguzCasadiego/ferryq/internal/handlers"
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
	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           api.New(pool, cfg.apiToken, slog.Default()),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	slog.Info("api listening", "addr", cfg.addr)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	slog.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

func work(ctx context.Context, cfg config, pool *pgxpool.Pool) error {
	w := ferryq.NewWorker(pool, workerID())
	w.Queue = cfg.queue
	w.Concurrency = cfg.concurrency
	w.Lease = cfg.lease
	w.Handlers["sleep"] = handlers.Sleep
	w.Handlers["webhook"] = handlers.Webhook(cfg.webhookHosts)
	slog.Info("worker started", "id", w.ID, "queue", w.Queue, "concurrency", w.Concurrency)
	w.Run(ctx)
	slog.Info("worker stopped", "id", w.ID)
	return nil
}
