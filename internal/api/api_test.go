package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/juandguzCasadiego/ferryq"
	"github.com/juandguzCasadiego/ferryq/internal/api"
	"github.com/juandguzCasadiego/ferryq/internal/migrate"
	"github.com/juandguzCasadiego/ferryq/internal/testdb"
)

const token = "test-token"

type client struct {
	t    *testing.T
	h    http.Handler
	pool *pgxpool.Pool
}

func newClient(t *testing.T) client {
	pool := testdb.New(t)
	if err := migrate.Up(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return client{t, api.New(pool, token, slog.New(slog.DiscardHandler)), pool}
}

// do sends a request, checks the status and decodes the body into out.
func (c client) do(method, path, body string, wantStatus int, out any) {
	c.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	c.h.ServeHTTP(rec, req)
	if rec.Code != wantStatus {
		c.t.Fatalf("%s %s: status %d, want %d: %s", method, path, rec.Code, wantStatus, rec.Body)
	}
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			c.t.Fatal(err)
		}
	}
}

type created struct {
	ID      int64
	Created bool
}

func TestCreateAndGet(t *testing.T) {
	c := newClient(t)
	body := `{"kind":"email","payload":{"to":"a@example.com"},"unique_key":"u1","priority":3}`
	var first, second created
	c.do("POST", "/v1/jobs", body, http.StatusCreated, &first)
	c.do("POST", "/v1/jobs", body, http.StatusOK, &second)
	if second.Created || second.ID != first.ID {
		t.Errorf("repeat with the same key: %+v, want job %d", second, first.ID)
	}

	var job ferryq.Job
	c.do("GET", fmt.Sprintf("/v1/jobs/%d", first.ID), "", http.StatusOK, &job)
	if job.Kind != "email" || job.Priority != 3 || job.State != ferryq.Pending ||
		!strings.Contains(string(job.Payload), "a@example.com") {
		t.Errorf("got %+v", job)
	}
}

func TestBadRequests(t *testing.T) {
	c := newClient(t)
	for body, status := range map[string]int{
		`{`:                               400,
		`{}`:                              400,
		`{"kind":"k","typo":1}`:           400,
		`{"kind":"k","priority":70000}`:   400,
		`{"kind":"k","delay_seconds":-1}`: 400,
		`{"kind":"k","max_attempts":101}`: 400,
		`{"kind":"k","payload":"\u0000"}`: 400,
		`{"kind":"` + strings.Repeat("k", 1<<20) + `"}`: 413,
	} {
		c.do("POST", "/v1/jobs", body, status, nil)
	}
	c.do("GET", "/v1/jobs/abc", "", 400, nil)
	c.do("GET", "/v1/jobs/999", "", 404, nil)
	c.do("GET", "/v1/jobs?state=lost", "", 400, nil)
	c.do("GET", "/v1/jobs?limit=0", "", 400, nil)
	c.do("POST", "/v1/jobs/999/requeue", "", 404, nil)
}

func TestTokenIsRequired(t *testing.T) {
	c := newClient(t)
	for _, header := range []string{"", "Bearer wrong", token} {
		req := httptest.NewRequest("GET", "/v1/jobs", nil)
		req.Header.Set("Authorization", header)
		rec := httptest.NewRecorder()
		c.h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("Authorization %q: status %d", header, rec.Code)
		}
	}
}

func TestListPages(t *testing.T) {
	c := newClient(t)
	for range 5 {
		c.do("POST", "/v1/jobs", `{"kind":"k"}`, http.StatusCreated, nil)
	}
	var page struct{ Jobs []ferryq.Job }
	c.do("GET", "/v1/jobs?limit=3", "", http.StatusOK, &page)
	if len(page.Jobs) != 3 {
		t.Fatalf("first page has %d jobs", len(page.Jobs))
	}
	next := fmt.Sprintf("/v1/jobs?limit=3&before=%d", page.Jobs[2].ID)
	c.do("GET", next, "", http.StatusOK, &page)
	if len(page.Jobs) != 2 {
		t.Errorf("second page has %d jobs, want 2", len(page.Jobs))
	}
}

func TestRequeueDeadJob(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()
	var job created
	c.do("POST", "/v1/jobs", `{"kind":"k","max_attempts":1,"unique_key":"u"}`, http.StatusCreated, &job)
	requeue := fmt.Sprintf("/v1/jobs/%d/requeue", job.ID)
	c.do("POST", requeue, "", http.StatusConflict, nil) // still pending

	kill := func() int {
		jobs, err := ferryq.Claim(ctx, c.pool, "default", "w", 1, time.Minute)
		if err != nil || len(jobs) != 1 {
			t.Fatalf("claim: %v, %v", jobs, err)
		}
		if err := ferryq.Fail(ctx, c.pool, jobs[0], errors.New("boom"), 0); err != nil {
			t.Fatal(err)
		}
		return jobs[0].Attempt
	}
	kill()

	var dead struct{ Jobs []ferryq.Job }
	c.do("GET", "/v1/jobs?state=dead", "", http.StatusOK, &dead)
	if len(dead.Jobs) != 1 || dead.Jobs[0].ID != job.ID {
		t.Fatalf("dead jobs: %+v", dead.Jobs)
	}

	c.do("POST", requeue, "", http.StatusNoContent, nil)
	if attempt := kill(); attempt != 2 {
		t.Errorf("attempt after requeue is %d, want 2: the counter must not restart", attempt)
	}
}

func TestRequeueRespectsUniqueKey(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()
	var job created
	body := `{"kind":"k","max_attempts":1,"unique_key":"u"}`
	c.do("POST", "/v1/jobs", body, http.StatusCreated, &job)
	jobs, err := ferryq.Claim(ctx, c.pool, "default", "w", 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := ferryq.Fail(ctx, c.pool, jobs[0], errors.New("boom"), 0); err != nil {
		t.Fatal(err)
	}
	c.do("POST", "/v1/jobs", body, http.StatusCreated, nil)
	c.do("POST", fmt.Sprintf("/v1/jobs/%d/requeue", job.ID), "", http.StatusConflict, nil)
}
