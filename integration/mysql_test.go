package integration

import (
	"context"
	"database/sql"
	"os"
	"testing"

	_ "github.com/go-sql-driver/mysql"

	"github.com/vesforge/fsm/store/mysql"
)

func TestMySQLIntegration(t *testing.T) {
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		t.Skip("MYSQL_DSN not set")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("PingContext: %v", err)
	}

	store, err := mysql.New(db, mysql.WithTablePrefix("it"))
	if err != nil {
		t.Fatalf("mysql.New: %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	reset := func(t *testing.T) {
		t.Helper()
		for _, table := range []string{
			"it_fsm_instances",
			"it_fsm_transitions",
		} {
			if _, err := db.ExecContext(ctx, "TRUNCATE TABLE "+table); err != nil {
				t.Fatalf("TRUNCATE %s: %v", table, err)
			}
		}
	}

	runFSMIntegrationSuite(t, db, store.FSM(), reset)
}
