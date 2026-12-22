package ferryq_test

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/juandguzCasadiego/ferryq"
)

const crashSchemaEnv = "FERRYQ_CRASH_TEST_SCHEMA"

// TestMain lets the test binary run itself again as a worker process, which
// is what TestKilledWorkersLoseNoJobs kills.
func TestMain(m *testing.M) {
	if schema := os.Getenv(crashSchemaEnv); schema != "" {
		if err := crashWorker(schema); err != nil {
			fmt.Fprintln(os.Stderr, "crash worker:", err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

func crashWorker(schema string) error {
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(os.Getenv("FERRYQ_TEST_DATABASE_URL"))
	if err != nil {
		return err
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	w := newWorker(pool, fmt.Sprintf("pid-%d", os.Getpid()), func(ctx context.Context, job ferryq.Job) error {
		time.Sleep(10 * time.Millisecond)
		_, err := pool.Exec(ctx, `INSERT INTO effects (job_id, attempt) VALUES ($1, $2)`, job.ID, job.Attempt)
		return err
	})
	w.Lease = time.Second
	w.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	w.Run(ctx) // until it is killed
	return nil
}

func TestKilledWorkersLoseNoJobs(t *testing.T) {
	if testing.Short() {
		t.Skip("starts and kills processes")
	}
	const jobs, workers, kills = 5000, 4, 20

	pool := setup(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE effects (job_id bigint NOT NULL, attempt int NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	// Enough attempts that being killed never makes a job dead.
	if _, err := pool.Exec(ctx, `INSERT INTO jobs (kind, max_attempts)
		SELECT 'k', 100 FROM generate_series(1, $1::int)`, jobs); err != nil {
		t.Fatal(err)
	}

	spawn := func() *exec.Cmd {
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(), crashSchemaEnv+"="+pool.Config().ConnConfig.RuntimeParams["search_path"])
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	kill := func(cmd *exec.Cmd) {
		_ = cmd.Process.Kill() // SIGKILL: no chance to clean up
		_ = cmd.Wait()
	}
	running := make([]*exec.Cmd, workers)
	for i := range running {
		running[i] = spawn()
	}
	defer func() {
		for _, cmd := range running {
			kill(cmd)
		}
	}()

	count := func(sql string) (n int) {
		t.Helper()
		if err := pool.QueryRow(ctx, sql).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	interrupted := 0
	for range kills {
		time.Sleep(200 * time.Millisecond)
		i := rand.N(workers)
		pid := running[i].Process.Pid
		kill(running[i])
		interrupted += count(fmt.Sprintf(`SELECT count(*) FROM jobs WHERE leased_by = 'pid-%d'`, pid))
		running[i] = spawn()
	}
	if interrupted == 0 {
		t.Fatal("no job was interrupted, so the test proved nothing")
	}

	deadline := time.Now().Add(time.Minute)
	for count(`SELECT count(*) FROM jobs WHERE state <> 'done'`) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d jobs did not finish", count(`SELECT count(*) FROM jobs WHERE state <> 'done'`))
		}
		time.Sleep(50 * time.Millisecond)
	}
	if n := count(`SELECT count(DISTINCT job_id) FROM effects`); n != jobs {
		t.Errorf("%d jobs took effect, want %d", n, jobs)
	}
	t.Logf("killed %d workers and interrupted %d jobs: all %d finished, %d ran more than once", kills, interrupted, jobs,
		count(`SELECT count(*) FROM (SELECT 1 FROM effects GROUP BY job_id HAVING count(*) > 1) AS repeated`))
}
