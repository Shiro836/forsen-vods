package db_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/Shiro836/forsen-vods/internal/db"
)

var (
	pgHarnessOnce sync.Once
	pgHarnessDSN  string
	pgHarnessErr  error
	pgContainer   *postgres.PostgresContainer
)

func TestMain(m *testing.M) {
	code := m.Run()
	if pgContainer != nil {
		_ = testcontainers.TerminateContainer(pgContainer)
	}
	os.Exit(code)
}

func openTestStore(t *testing.T) *db.Store {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping PostgreSQL testcontainers integration test in -short mode")
	}

	dsn := ensureTestPostgresDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	store, err := db.Open(ctx, dsn, 1, 8)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if st := store.PoolStats(); st.AcquiredConns != 0 {
			t.Errorf("connection leak detected: AcquiredConns = %d, want 0", st.AcquiredConns)
		}
		store.Close()
	})

	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("store.Migrate: %v", err)
	}
	return store
}

func ensureTestPostgresDSN(t *testing.T) string {
	t.Helper()
	if dsn := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL")); dsn != "" {
		return dsn
	}

	pgHarnessOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		ctr, err := postgres.Run(ctx,
			"postgres:17-alpine",
			postgres.WithDatabase("baj_vods_test"),
			postgres.WithUsername("postgres"),
			postgres.WithPassword("postgres"),
			postgres.BasicWaitStrategies(),
		)
		if err != nil {
			pgHarnessErr = fmt.Errorf("start postgres:17-alpine container: %w", err)
			return
		}
		connStr, err := ctr.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			_ = testcontainers.TerminateContainer(ctr)
			pgHarnessErr = fmt.Errorf("get postgres connection string: %w", err)
			return
		}
		pgContainer = ctr
		pgHarnessDSN = connStr
	})

	if pgHarnessErr != nil {
		t.Fatalf("testcontainers postgres unavailable: %v", pgHarnessErr)
	}
	return pgHarnessDSN
}

func strPtr(s string) *string { return &s }
