package integration

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"

	_ "github.com/go-sql-driver/mysql"

	"github.com/vesforge/fsm/core"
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
	// Re-running Migrate must be idempotent (including 0002_entity_id_index.sql Error 1061 tolerance).
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate: %v", err)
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

	t.Run("interpolateParams=true metadata JSON string binding", func(t *testing.T) {
		reset(t)
		sep := "&"
		if !strings.Contains(dsn, "?") {
			sep = "?"
		}
		ipDB, err := sql.Open("mysql", dsn+sep+"interpolateParams=true")
		if err != nil {
			t.Fatalf("sql.Open interpolateParams=true: %v", err)
		}
		t.Cleanup(func() { _ = ipDB.Close() })
		ipStore, err := mysql.New(ipDB, mysql.WithTablePrefix("it"))
		if err != nil {
			t.Fatalf("mysql.New interpolateParams=true: %v", err)
		}
		m := buildOrderMachine(t)
		r, err := core.NewRunner(ipStore.FSM(), m)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := r.Init(ctx, "order", "ip-1", core.WithInitialMetadata(map[string]string{"k": "v"})); err != nil {
			t.Fatalf("Init under interpolateParams=true: %v", err)
		}
		if _, err := r.Fire(ctx, "order", "ip-1", eventPay, orderCtx{allow: true},
			core.WithInstanceMetadata(map[string]string{"stage": "paid"}),
			core.WithTransitionMetadata(map[string]string{"by": "it"}),
		); err != nil {
			t.Fatalf("Fire under interpolateParams=true: %v", err)
		}
		loaded, err := r.Load(ctx, "order", "ip-1")
		if err != nil {
			t.Fatalf("Load under interpolateParams=true: %v", err)
		}
		if loaded.Metadata["stage"] != "paid" {
			t.Fatalf("expected instance metadata stage=paid, got %+v", loaded.Metadata)
		}
		recs, err := r.Audit(ctx, "order", "ip-1")
		if err != nil {
			t.Fatalf("Audit under interpolateParams=true: %v", err)
		}
		if len(recs) != 1 || recs[0].Metadata["by"] != "it" {
			t.Fatalf("expected audit metadata by=it, got %+v", recs)
		}
	})
}
