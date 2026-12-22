package main

import (
	"strings"
	"testing"
	"time"
)

func env(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

func TestLoadConfigDefaults(t *testing.T) {
	c, err := loadConfig(env(map[string]string{
		"DATABASE_URL": "postgres://db", "FERRYQ_WEBHOOK_HOSTS": "a.example, b.example:8443,",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.addr != ":8080" || c.queue != "default" || c.concurrency != 10 || c.lease != 30*time.Second {
		t.Errorf("defaults: %+v", c)
	}
	if len(c.webhookHosts) != 2 || c.webhookHosts[1] != "b.example:8443" {
		t.Errorf("hosts: %q", c.webhookHosts)
	}
}

func TestLoadConfigReportsEveryProblem(t *testing.T) {
	_, err := loadConfig(env(map[string]string{"FERRYQ_CONCURRENCY": "0", "FERRYQ_LEASE": "soon"}))
	if err == nil {
		t.Fatal("want an error")
	}
	for _, name := range []string{"DATABASE_URL", "FERRYQ_CONCURRENCY", "FERRYQ_LEASE"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error does not mention %s: %v", name, err)
		}
	}
}
