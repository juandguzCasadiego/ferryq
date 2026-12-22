package metrics_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/juandguzCasadiego/ferryq"
	"github.com/juandguzCasadiego/ferryq/internal/metrics"
	"github.com/juandguzCasadiego/ferryq/internal/migrate"
	"github.com/juandguzCasadiego/ferryq/internal/testdb"
)

func scrape(t *testing.T, h http.Handler, want ...string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range want {
		if !strings.Contains("\n"+rec.Body.String(), "\n"+line+"\n") {
			t.Errorf("missing line %s in:\n%s", line, rec.Body)
		}
	}
}

func TestRecorder(t *testing.T) {
	r := metrics.NewRecorder([]string{"email"})
	job := ferryq.Job{Queue: `a"b`, Kind: "email"}
	r.Observe(job, ferryq.Succeeded, 100*time.Millisecond) // exactly on a bucket limit
	r.Observe(job, ferryq.Succeeded, time.Hour)
	r.Observe(ferryq.Job{Queue: "q", Kind: "made-up"}, ferryq.Buried, 0)

	scrape(t, r,
		`ferryq_job_attempts_total{queue="a\"b",kind="email",outcome="succeeded"} 2`,
		`ferryq_job_attempts_total{queue="q",kind="unknown",outcome="buried"} 1`,
		`ferryq_job_duration_seconds_bucket{queue="a\"b",kind="email",le="0.025"} 0`,
		`ferryq_job_duration_seconds_bucket{queue="a\"b",kind="email",le="0.1"} 1`,
		`ferryq_job_duration_seconds_bucket{queue="a\"b",kind="email",le="600"} 1`,
		`ferryq_job_duration_seconds_bucket{queue="a\"b",kind="email",le="+Inf"} 2`,
		`ferryq_job_duration_seconds_count{queue="a\"b",kind="email"} 2`,
	)
}

func TestQueueDepth(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	if err := migrate.Up(ctx, pool); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, _, err := ferryq.Enqueue(ctx, pool, ferryq.NewJob{Kind: "k"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ferryq.Claim(ctx, pool, "default", "w", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	scrape(t, metrics.QueueDepth(pool),
		`ferryq_jobs{queue="default",state="pending"} 2`,
		`ferryq_jobs{queue="default",state="running"} 1`,
		`ferryq_jobs{queue="default",state="dead"} 0`,
	)
}
