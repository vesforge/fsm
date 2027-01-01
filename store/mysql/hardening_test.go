package mysql

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vesforge/fsm/core"
)

type fakeSliceStateError struct {
	Number   uint16
	SQLState []byte
	Message  string
}

func (e *fakeSliceStateError) Error() string { return e.Message }

func TestHardeningDuplicateKeyDetection(t *testing.T) {
	if !isDuplicateKeyError(&fakeSliceStateError{Number: 1062, SQLState: []byte("23000"), Message: "x"}) {
		t.Fatal("expected []byte 23000 to match")
	}
	if isDuplicateKeyError(&fakeSliceStateError{Number: 1062, SQLState: []byte("22001"), Message: "x"}) {
		t.Fatal("expected unrecognized []byte SQLState not to match")
	}
	if isDuplicateKeyError(errors.New("Error 1062 (23000): something else")) {
		t.Fatal("string fallback must require Duplicate entry")
	}
	if !isDuplicateKeyError(errors.New("Error 1062 (23000): Duplicate entry 'x' for key 'PRIMARY'")) {
		t.Fatal("expected string fallback to match")
	}
}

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
			if strings.Contains(query, "SELECT metadata, created_at") {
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

func TestHardeningMigrateIdempotencyDuplicateIndex1061AndOffsetClamping(t *testing.T) {
	t.Run("re-running Migrate tolerates Error 1061 on comment-prefixed 0002 CREATE INDEX", func(t *testing.T) {
		indexCalls := 0
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				if strings.Contains(query, "idx_fsm_transitions_entity_id") {
					indexCalls++
					if indexCalls > 1 {
						return nil, &fakeMySQLError{
							Number:   1061,
							SQLState: [5]byte{'4', '2', '0', '0', '0'},
							Message:  "Duplicate key name 'idx_fsm_transitions_entity_id'",
						}
					}
				}
				return driver.RowsAffected(0), nil
			},
		}
		db := newMockSQLDB(t, state)
		st, err := New(db)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Migrate(context.Background()); err != nil {
			t.Fatalf("first Migrate: %v", err)
		}
		if err := st.Migrate(context.Background()); err != nil {
			t.Fatalf("second Migrate must tolerate Error 1061 on 0002_entity_id_index.sql: %v", err)
		}
		if indexCalls != 2 {
			t.Fatalf("expected 2 CREATE INDEX attempts, got %d", indexCalls)
		}
	})

	t.Run("isDuplicateIndexNameError checks comment-stripped CREATE INDEX and structured 1061", func(t *testing.T) {
		commented := "-- leading comment\nCREATE INDEX idx_x ON t (a)"
		if !isDuplicateIndexNameError(commented, &fakeMySQLError{Number: 1061, SQLState: [5]byte{'4', '2', '0', '0', '0'}, Message: "Duplicate key name"}) {
			t.Fatal("expected structured 1061 on commented CREATE INDEX to match")
		}
		if !isDuplicateIndexNameError(commented, errors.New("Error 1061 (42000): Duplicate key name 'idx_x'")) {
			t.Fatal("expected string fallback 1061 on commented CREATE INDEX to match")
		}
		if isDuplicateIndexNameError(commented, &fakeMySQLError{Number: 1062, SQLState: [5]byte{'2', '3', '0', '0', '0'}, Message: "Error 1061 (42000): Duplicate key name"}) {
			t.Fatal("non-1061 structured error must not match duplicate index")
		}
		if isDuplicateIndexNameError("CREATE TABLE t (id INT)", &fakeMySQLError{Number: 1061, SQLState: [5]byte{'4', '2', '0', '0', '0'}, Message: "Duplicate key name"}) {
			t.Fatal("non-CREATE INDEX statement must not match")
		}
	})

	t.Run("MigrateFile and Audit MaxAuditOffset clamping", func(t *testing.T) {
		state := &mockDBState{}
		db := newMockSQLDB(t, state)
		st, err := New(db, WithTablePrefix("ord"))
		if err != nil {
			t.Fatal(err)
		}
		if err := st.MigrateFile(context.Background(), "../bad.sql"); err == nil {
			t.Fatal("expected invalid migration filename error")
		}
		if err := st.MigrateFile(context.Background(), "0002_entity_id_index.sql"); err != nil {
			t.Fatalf("MigrateFile: %v", err)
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
	})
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
