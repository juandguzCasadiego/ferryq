package main

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type config struct {
	databaseURL  string
	addr         string
	adminAddr    string // metrics and health checks, not meant to be public
	apiToken     string
	queue        string
	concurrency  int
	lease        time.Duration
	webhookHosts []string
}

// loadConfig reads the environment. It reports every problem at once.
func loadConfig(getenv func(string) string) (config, error) {
	var errs []error
	get := func(key, fallback string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return fallback
	}
	c := config{
		databaseURL: getenv("DATABASE_URL"),
		addr:        get("FERRYQ_ADDR", ":8080"),
		adminAddr:   get("FERRYQ_ADMIN_ADDR", ":9090"),
		apiToken:    getenv("FERRYQ_API_TOKEN"),
		queue:       get("FERRYQ_QUEUE", "default"),
	}
	if c.databaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	var err error
	if c.concurrency, err = strconv.Atoi(get("FERRYQ_CONCURRENCY", "10")); err != nil || c.concurrency < 1 {
		errs = append(errs, errors.New("FERRYQ_CONCURRENCY must be a positive number"))
	}
	if c.lease, err = time.ParseDuration(get("FERRYQ_LEASE", "30s")); err != nil || c.lease < time.Second {
		errs = append(errs, errors.New("FERRYQ_LEASE must be a duration of at least 1s"))
	}
	for h := range strings.SplitSeq(getenv("FERRYQ_WEBHOOK_HOSTS"), ",") {
		if h = strings.TrimSpace(h); h != "" {
			c.webhookHosts = append(c.webhookHosts, h)
		}
	}
	return c, errors.Join(errs...)
}

// workerID is unique per process: the host name is the pod name in Kubernetes.
func workerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}
