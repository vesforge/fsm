package integration

import (
	"context"
	"database/sql"
	"os"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/vesforge/fsm/store/postgres"
)

func TestPostgresIntegration(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN not set")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("PingContext: %v", err)
	}

	store, err := postgres.New(db, postgres.WithSchema("fsm_it"), postgres.WithTablePrefix("it"))
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	// Re-running Migrate must be idempotent.
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}

	reset := func(t *testing.T) {
		t.Helper()
		for _, table := range []string{
			"fsm_it.it_fsm_instances",
			"fsm_it.it_fsm_transitions",
		} {
			if _, err := db.ExecContext(ctx, "TRUNCATE TABLE "+table); err != nil {
				t.Fatalf("TRUNCATE %s: %v", table, err)
			}
		}
	}

	runFSMIntegrationSuite(t, db, store.FSM(), reset)
}
