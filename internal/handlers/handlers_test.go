package handlers_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/juandguzCasadiego/ferryq"
	"github.com/juandguzCasadiego/ferryq/internal/handlers"
)

func TestWebhook(t *testing.T) {
	var gotBody, gotKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			b, _ := io.ReadAll(r.Body)
			gotBody, gotKey = string(b), r.Header.Get("Idempotency-Key")
		case "/redirect":
			http.Redirect(w, r, "/ok", http.StatusFound)
		default:
			w.WriteHeader(http.StatusBadGateway)
		}
	}))
	defer srv.Close()
	hook := handlers.Webhook([]string{strings.TrimPrefix(srv.URL, "http://")})

	call := func(url string) error {
		payload := fmt.Sprintf(`{"url":%q,"body":{"n":1}}`, url)
		return hook(context.Background(), ferryq.Job{ID: 7, Payload: []byte(payload)})
	}
	if err := call(srv.URL + "/ok"); err != nil {
		t.Fatal(err)
	}
	if gotBody != `{"n":1}` || gotKey != "ferryq-7" {
		t.Errorf("body %q, key %q", gotBody, gotKey)
	}
	for _, url := range []string{
		srv.URL + "/broken", srv.URL + "/redirect",
		"http://169.254.169.254/", "file:///etc/passwd",
	} {
		if err := call(url); err == nil {
			t.Errorf("%s: want an error", url)
		}
	}
}
