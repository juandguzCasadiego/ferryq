// Package handlers holds the job kinds that the ferryq binary can run.
package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/juandguzCasadiego/ferryq"
)

// Sleep waits for {"ms": n}. It is meant for demos and load tests.
func Sleep(ctx context.Context, job ferryq.Job) error {
	var p struct {
		MS int `json:"ms"`
	}
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		return fmt.Errorf("decode payload: %w", err)
	}
	select {
	case <-time.After(time.Duration(p.MS) * time.Millisecond):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Webhook returns a handler that POSTs {"url": ..., "body": ...}. Only the
// given hosts can be called, so that whoever can enqueue a job cannot use the
// worker to reach services on its private network.
func Webhook(hosts []string) ferryq.Handler {
	client := &http.Client{
		Timeout: 30 * time.Second,
		// A redirect could lead outside the allowed hosts.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, job ferryq.Job) error {
		var p struct {
			URL  string          `json:"url"`
			Body json.RawMessage `json:"body"`
		}
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return fmt.Errorf("decode payload: %w", err)
		}
		u, err := url.Parse(p.URL)
		if err != nil {
			return errors.New("url is not valid")
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("scheme %q is not allowed", u.Scheme)
		}
		if !slices.Contains(hosts, u.Host) {
			return fmt.Errorf("host %q is not allowed", u.Host)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(p.Body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		// Delivery is at least once, so receivers need a key to drop repeats.
		req.Header.Set("Idempotency-Key", "ferryq-"+strconv.FormatInt(job.ID, 10))
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)) // lets the connection be reused
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			return fmt.Errorf("webhook answered %s", resp.Status)
		}
		return nil
	}
}
