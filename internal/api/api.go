// Package api exposes the queue over HTTP.
package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/juandguzCasadiego/ferryq"
)

const (
	maxBody         = 1 << 20
	maxAttempts     = 100
	maxPage         = 200
	defaultPage     = 50
	requeueAttempts = 5
)

type server struct {
	db  ferryq.DB
	log *slog.Logger
}

// New returns the API handler. Every request must carry token as a bearer
// token.
func New(db ferryq.DB, token string, log *slog.Logger) http.Handler {
	s := &server{db: db, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", s.create)
	mux.HandleFunc("GET /v1/jobs", s.list)
	mux.HandleFunc("GET /v1/jobs/{id}", s.get)
	mux.HandleFunc("POST /v1/jobs/{id}/requeue", s.requeue)
	return requireToken(token, mux)
}

func requireToken(token string, next http.Handler) http.Handler {
	want := sha256.Sum256([]byte(token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		// Hashing first gives both sides the same length to compare.
		sum := sha256.Sum256([]byte(got))
		if !ok || subtle.ConstantTimeCompare(sum[:], want[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "missing or wrong token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

type createRequest struct {
	Queue        string          `json:"queue"`
	Kind         string          `json:"kind"`
	Payload      json.RawMessage `json:"payload"`
	Priority     int16           `json:"priority"`
	DelaySeconds int             `json:"delay_seconds"`
	MaxAttempts  int             `json:"max_attempts"`
	UniqueKey    string          `json:"unique_key"`
}

func (s *server) create(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeError(w, http.StatusRequestEntityTooLarge, "body is larger than 1 MiB")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	switch {
	case req.Kind == "":
		writeError(w, http.StatusBadRequest, "kind is required")
		return
	case req.DelaySeconds < 0:
		writeError(w, http.StatusBadRequest, "delay_seconds cannot be negative")
		return
	case req.MaxAttempts < 0 || req.MaxAttempts > maxAttempts:
		writeError(w, http.StatusBadRequest, fmt.Sprintf("max_attempts must be between 1 and %d", maxAttempts))
		return
	}

	job := ferryq.NewJob{
		Queue: req.Queue, Kind: req.Kind, Priority: req.Priority,
		Delay:       time.Duration(req.DelaySeconds) * time.Second,
		MaxAttempts: req.MaxAttempts, UniqueKey: req.UniqueKey,
	}
	if req.Payload != nil {
		job.Payload = req.Payload
	}
	id, created, err := ferryq.Enqueue(r.Context(), s.db, job)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		w.Header().Set("Location", fmt.Sprintf("/v1/jobs/%d", id))
	}
	writeJSON(w, status, map[string]any{"id": id, "created": created})
}

func (s *server) get(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := ferryq.Get(r.Context(), s.db, id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *server) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := ferryq.Filter{Queue: q.Get("queue"), State: ferryq.State(q.Get("state")), Limit: defaultPage}
	switch f.State {
	case "", ferryq.Pending, ferryq.Running, ferryq.Done, ferryq.Dead:
	default:
		writeError(w, http.StatusBadRequest, "state must be pending, running, done or dead")
		return
	}
	var err error
	if v := q.Get("limit"); v != "" {
		if f.Limit, err = strconv.Atoi(v); err != nil || f.Limit < 1 || f.Limit > maxPage {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("limit must be between 1 and %d", maxPage))
			return
		}
	}
	if v := q.Get("before"); v != "" {
		if f.Before, err = strconv.ParseInt(v, 10, 64); err != nil || f.Before < 1 {
			writeError(w, http.StatusBadRequest, "before must be a job id")
			return
		}
	}
	jobs, err := ferryq.List(r.Context(), s.db, f)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *server) requeue(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	if err := ferryq.Requeue(r.Context(), s.db, id, requeueAttempts); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "job id must be a number")
		return 0, false
	}
	return id, true
}

// fail maps an error from the queue to a response. Unexpected errors are
// logged and not shown to the client.
func (s *server) fail(w http.ResponseWriter, r *http.Request, err error) {
	pgErr, isPg := errors.AsType[*pgconn.PgError](err)
	switch {
	case errors.Is(err, ferryq.ErrNotFound):
		writeError(w, http.StatusNotFound, "job not found")
	case errors.Is(err, ferryq.ErrNotDead):
		writeError(w, http.StatusConflict, "only dead jobs can be requeued")
	case errors.Is(err, ferryq.ErrDuplicate):
		writeError(w, http.StatusConflict, "another active job has the same unique key")
	case isPg && strings.HasPrefix(pgErr.Code, "22"): // data exception, such as \u0000 in jsonb
		writeError(w, http.StatusBadRequest, pgErr.Message)
	default:
		s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the client is gone if this fails
}
