package postgres

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vesforge/fsm/core"
)

func TestHardeningTransitionRejectsRawDB(t *testing.T) {
	db := newMockSQLDB(t, &mockDBState{})
	st, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.FSM().Transition(core.WithTx(context.Background(), db), core.TransitionRequest{EntityType: "a", EntityID: "1"}, nil)
	if !errors.Is(err, core.ErrNonTransactionalDBTX) {
		t.Fatalf("expected ErrNonTransactionalDBTX, got %v", err)
	}
}

func TestHardeningSavepointRollbackFailuresSurface(t *testing.T) {
	rbErr := errors.New("rollback boom")
	relErr := errors.New("release boom")
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	state := &mockDBState{
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			switch {
			case strings.HasPrefix(query, "ROLLBACK TO SAVEPOINT"):
				return nil, rbErr
			case strings.HasPrefix(query, "RELEASE SAVEPOINT"):
				return nil, relErr
			}
			return driver.RowsAffected(1), nil
		},
		queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			if strings.Contains(query, "RETURNING metadata, created_at") {
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{}`), now}},
				}, nil
			}
			return &mockRows{}, nil
		},
	}
	db := newMockSQLDB(t, state)
	st, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	hookCalled := false
	hookErr := errors.New("hook failed")
	hook := func(context.Context, core.TransitionRecord) error {
		hookCalled = true
		return hookErr
	}
	_, err = st.FSM().Transition(core.WithTx(context.Background(), tx), core.TransitionRequest{
		TransitionID: "tr-sp-err", EntityType: "a", EntityID: "1",
		FromState: "pending", Event: "go", ToState: "b", ExpectedVersion: 1, Now: now,
	}, hook)
	if !hookCalled {
		t.Fatal("expected txHook to be invoked before savepoint rollback")
	}
	if !errors.Is(err, hookErr) || !errors.Is(err, rbErr) || !errors.Is(err, relErr) {
		t.Fatalf("expected hookErr, rbErr, and relErr joined into error, got %v", err)
	}
}

func TestHardeningMigrateFileAndAuditOffsetClamping(t *testing.T) {
	state := &mockDBState{}
	db := newMockSQLDB(t, state)
	st, err := New(db, WithSchema("orders"), WithTablePrefix("ord"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.MigrateFile(context.Background(), "../bad.sql"); err == nil {
		t.Fatal("expected invalid migration filename error")
	}
	if err := st.MigrateFile(context.Background(), "0002_entity_id_index.sql"); err != nil {
		t.Fatalf("MigrateFile: %v", err)
	}
	var sawIndex bool
	for _, q := range state.queries {
		if strings.Contains(q.query, `"ord_idx_fsm_transitions_entity_id"`) {
			sawIndex = true
		}
	}
	if !sawIndex {
		t.Fatalf("expected 0002 index migration executed, got %+v", state.queries)
	}

	var capturedOffset any
	state.queryFn = func(_ string, args []driver.NamedValue, _ bool) (driver.Rows, error) {
		if len(args) >= 2 {
			capturedOffset = args[len(args)-1].Value
		}
		return &mockRows{cols: []string{"id", "entity_type", "entity_id", "from_state", "event", "to_state", "version", "actor", "reason", "metadata", "created_at"}}, nil
	}
	if _, err := st.FSM().Audit(context.Background(), core.AuditQuery{Offset: core.MaxAuditOffset + 500}); err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if capturedOffset != int64(core.MaxAuditOffset) {
		t.Fatalf("expected offset clamped to %d, got %v", core.MaxAuditOffset, capturedOffset)
	}
}

func TestHardeningWithTxNilClearsOwnedTx(t *testing.T) {
	db := newMockSQLDB(t, &mockDBState{})
	st, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	owned := st.withOwnedTx(context.Background(), tx)
	if st.txOrNil(owned) == nil {
		t.Fatal("expected owned tx to be visible")
	}
	if st.txOrNil(core.WithTx(owned, nil)) != nil {
		t.Fatal("core.WithTx(ctx, nil) must clear store-owned tx")
	}
}
