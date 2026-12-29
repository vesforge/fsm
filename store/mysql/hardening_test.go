package mysql

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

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

	hookErr := errors.New("hook failed")
	hook := func(context.Context, core.TransitionRecord) error { return hookErr }
	_, err = st.FSM().Transition(core.WithTx(context.Background(), tx), core.TransitionRequest{EntityType: "a", EntityID: "1", ToState: "b"}, hook)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, rbErr) || !errors.Is(err, relErr) {
		t.Fatalf("expected rollback and release failures joined into the error, got %v", err)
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
