package fsm

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"

	"github.com/vesforge/fsm/core"
)

type queryCapturingStore struct {
	limitCapturingStore
	last core.AuditQuery
}

func (s *queryCapturingStore) Audit(_ context.Context, q core.AuditQuery) ([]core.TransitionRecord, error) {
	s.last = q
	return nil, nil
}

func TestSanitizeCell(t *testing.T) {
	in := "a\x1b[31mred\x1b[0m\nb\r\x00c\u2028d\u0085e\x7ff"
	got := sanitizeCell(in)
	for _, bad := range []string{"\x1b", "\n", "\r", "\x00", "\u2028", "\u0085", "\x7f"} {
		if strings.Contains(got, bad) {
			t.Fatalf("sanitizeCell left %q in %q", bad, got)
		}
	}
	if !strings.Contains(got, "red") || sanitizeCell("plain text é") != "plain text é" {
		t.Fatalf("sanitizeCell must keep printable text, got %q", got)
	}
}

func TestIsTransactionHandleRecoversFromPanics(t *testing.T) {
	if isTransactionHandle(context.Background(), nil) {
		t.Fatal("nil conn must not be a transaction handle")
	}
	// A zero-value handle has no pool or context wiring; must never panic.
	if isTransactionHandle(context.Background(), &db.DB{}) {
		t.Fatal("zero-value handle must not be a transaction handle")
	}
}

func TestAuditCommandOffsetAndAfterVersionFlags(t *testing.T) {
	st := &queryCapturingStore{}
	cmd := &auditCommand{storeOverride: st}
	if _, _, err := runCommandWithFlags(t, cmd, "-offset", "7", "-after-version", "3", "-id", "x"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if st.last.Offset != 7 || st.last.AfterVersion != 3 || st.last.EntityID != "x" {
		t.Fatalf("flags not forwarded: %+v", st.last)
	}
	if _, _, err := runCommandWithFlags(t, &auditCommand{storeOverride: st}, "-offset", strconv.Itoa(core.MaxAuditOffset+500)); err != nil {
		t.Fatalf("unexpected error clamping offset: %v", err)
	}
	if st.last.Offset != core.MaxAuditOffset {
		t.Fatalf("expected offset clamped to %d, got %d", core.MaxAuditOffset, st.last.Offset)
	}
	if _, _, err := runCommandWithFlags(t, &auditCommand{storeOverride: st}, "-offset", "-1"); err == nil {
		t.Fatal("expected error for negative -offset")
	}
	if _, _, err := runCommandWithFlags(t, &auditCommand{storeOverride: st}, "-after-version", "-1"); err == nil {
		t.Fatal("expected error for negative -after-version")
	}
}

func TestHardeningRegisterNilIncrementalMigrationsAndNonTxDBTX(t *testing.T) {
	if err := New(Config{}).Register(nil); err == nil {
		t.Fatal("expected Register(nil) to return an error without panicking")
	}

	pgDrv := &fakeLaravelDriver{scheme: "hpg", dialect: db.Postgres}
	myDrv := &fakeLaravelDriver{scheme: "hmy", dialect: db.MySQL}
	app, err := laravel.New(laravel.Options{
		Env:      config.NewEnv(nil),
		Drivers:  []db.Driver{pgDrv, myDrv},
		Packages: []laravel.Package{New(Config{})},
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.Database.URL = "hpg://localhost/app"
			cfg.Database.Connections = map[string]config.Connection{
				"mysql": {URL: "hmy://localhost/app"},
			}
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer func() { _ = app.Close() }()

	appCtx := app.Context(context.Background())

	// Incremental migration files run cleanly on both Postgres and MySQL.
	for _, cfg := range []Config{{}, {Connection: "mysql"}} {
		for _, file := range []string{"0001_init.sql", "0002_entity_id_index.sql"} {
			if err := migrateFileFromContext(appCtx, cfg, file); err != nil {
				t.Fatalf("migrateFileFromContext(%q, %q): %v", cfg.Connection, file, err)
			}
		}
	}

	// Non-transactional *db.DB passed via core.WithTx must be rejected with ErrNonTransactionalDBTX.
	for _, tc := range []struct {
		name string
		cfg  Config
		ctx  context.Context
	}{
		{name: "postgres", cfg: Config{}, ctx: appCtx},
		{name: "mysql", cfg: Config{Connection: "mysql"}, ctx: db.Connection(appCtx, "mysql")},
	} {
		t.Run("non-tx *db.DB rejected on "+tc.name, func(t *testing.T) {
			st, err := StoreFromContext(tc.ctx, tc.cfg)
			if err != nil {
				t.Fatalf("StoreFromContext: %v", err)
			}
			nonTxDB := db.From(tc.ctx)
			_, err = st.Transition(core.WithTx(tc.ctx, nonTxDB), core.TransitionRequest{
				TransitionID: "tr-nontx", EntityType: "order", EntityID: "1",
				FromState: "pending", Event: "pay", ToState: "paid", ExpectedVersion: 1,
			}, nil)
			if !errors.Is(err, core.ErrNonTransactionalDBTX) {
				t.Fatalf("expected ErrNonTransactionalDBTX for non-tx *db.DB, got %v", err)
			}
		})
	}
}
