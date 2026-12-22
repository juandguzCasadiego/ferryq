package migrate_test

import (
	"context"
	"sync"
	"testing"

	"github.com/juandguzCasadiego/ferryq/internal/migrate"
	"github.com/juandguzCasadiego/ferryq/internal/testdb"
)

func TestUpIsSafeToRunConcurrently(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := migrate.Up(ctx, pool); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()

	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&n); err != nil {
		t.Fatalf("jobs table is missing: %v", err)
	}
}
