// Package metrics exports counters in the Prometheus text format. The format
// is small enough to write by hand, which avoids a large dependency.
package metrics

import (
	"cmp"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/juandguzCasadiego/ferryq"
)

const contentType = "text/plain; version=0.0.4; charset=utf-8"

// buckets are the upper bounds of the duration histogram, in seconds.
var buckets = [...]float64{0.005, 0.025, 0.1, 0.5, 1, 5, 30, 120, 600}

type counterKey struct{ queue, kind, outcome string }
type histogramKey struct{ queue, kind string }

type histogram struct {
	counts [len(buckets) + 1]uint64 // the last one has no upper bound
	sum    float64
}

// Recorder counts the jobs processed by one worker.
type Recorder struct {
	kinds []string

	mu        sync.Mutex
	attempts  map[counterKey]uint64
	durations map[histogramKey]*histogram
}

// NewRecorder returns a Recorder that labels jobs with the given kinds. Any
// other kind is counted as "unknown", so that clients cannot create an
// unlimited number of time series.
func NewRecorder(kinds []string) *Recorder {
	return &Recorder{
		kinds:     kinds,
		attempts:  map[counterKey]uint64{},
		durations: map[histogramKey]*histogram{},
	}
}

// Observe has the signature of ferryq.Worker.Observe.
func (r *Recorder) Observe(job ferryq.Job, outcome ferryq.Outcome, d time.Duration) {
	kind := job.Kind
	if !slices.Contains(r.kinds, kind) {
		kind = "unknown"
	}
	seconds := d.Seconds()
	bucket, _ := slices.BinarySearch(buckets[:], seconds)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts[counterKey{job.Queue, kind, string(outcome)}]++
	key := histogramKey{job.Queue, kind}
	h := r.durations[key]
	if h == nil {
		h = &histogram{}
		r.durations[key] = h
	}
	h.counts[bucket]++
	h.sum += seconds
}

func (r *Recorder) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	var b strings.Builder
	r.write(&b)
	w.Header().Set("Content-Type", contentType)
	_, _ = io.WriteString(w, b.String())
}

func (r *Recorder) write(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()

	header(w, "ferryq_job_attempts_total", "counter", "Finished attempts by outcome.")
	for _, k := range slices.SortedFunc(maps.Keys(r.attempts), func(a, b counterKey) int {
		return cmp.Or(cmp.Compare(a.queue, b.queue), cmp.Compare(a.kind, b.kind), cmp.Compare(a.outcome, b.outcome))
	}) {
		fmt.Fprintf(w, "ferryq_job_attempts_total{queue=%s,kind=%s,outcome=%s} %d\n",
			quote(k.queue), quote(k.kind), quote(k.outcome), r.attempts[k])
	}

	header(w, "ferryq_job_duration_seconds", "histogram", "Time spent on each attempt.")
	for _, k := range slices.SortedFunc(maps.Keys(r.durations), func(a, b histogramKey) int {
		return cmp.Or(cmp.Compare(a.queue, b.queue), cmp.Compare(a.kind, b.kind))
	}) {
		h := r.durations[k]
		labels := fmt.Sprintf("queue=%s,kind=%s", quote(k.queue), quote(k.kind))
		var total uint64
		for i, n := range h.counts {
			total += n
			le := "+Inf"
			if i < len(buckets) {
				le = fmt.Sprint(buckets[i])
			}
			fmt.Fprintf(w, "ferryq_job_duration_seconds_bucket{%s,le=%q} %d\n", labels, le, total)
		}
		fmt.Fprintf(w, "ferryq_job_duration_seconds_sum{%s} %g\n", labels, h.sum)
		fmt.Fprintf(w, "ferryq_job_duration_seconds_count{%s} %d\n", labels, total)
	}
}

// QueueDepth reports the backlog, read from the database on each scrape.
// Finished jobs are left out because counting them would scan the whole table.
func QueueDepth(db ferryq.DB) http.Handler {
	type row struct {
		Queue                  string
		Pending, Running, Dead int64
		OldestDue              float64
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rows, err := db.Query(r.Context(), `
			SELECT queue,
			       count(*) FILTER (WHERE state = 'pending'),
			       count(*) FILTER (WHERE state = 'running'),
			       count(*) FILTER (WHERE state = 'dead'),
			       coalesce(extract(epoch FROM now() - min(run_at)
			           FILTER (WHERE state = 'pending' AND run_at <= now())), 0)::float8
			FROM jobs WHERE state = 'pending' OR state = 'running' OR state = 'dead'
			GROUP BY queue ORDER BY queue`)
		if err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		queues, err := pgx.CollectRows(rows, pgx.RowToStructByPos[row])
		if err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", contentType)
		header(w, "ferryq_jobs", "gauge", "Jobs in the queue by state.")
		for _, q := range queues {
			name := quote(q.Queue)
			fmt.Fprintf(w, "ferryq_jobs{queue=%s,state=\"pending\"} %d\n", name, q.Pending)
			fmt.Fprintf(w, "ferryq_jobs{queue=%s,state=\"running\"} %d\n", name, q.Running)
			fmt.Fprintf(w, "ferryq_jobs{queue=%s,state=\"dead\"} %d\n", name, q.Dead)
		}
		header(w, "ferryq_oldest_due_job_seconds", "gauge", "How long the oldest due job has waited.")
		for _, q := range queues {
			fmt.Fprintf(w, "ferryq_oldest_due_job_seconds{queue=%s} %g\n", quote(q.Queue), q.OldestDue)
		}
	})
}

func header(w io.Writer, name, kind, help string) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

var escaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)

func quote(s string) string { return `"` + escaper.Replace(s) + `"` }
