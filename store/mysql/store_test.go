package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vesforge/fsm/core"
)

type recordedQuery struct {
	query string
	args  []driver.NamedValue
	inTx  bool
}

type mockDBState struct {
	mu        sync.Mutex
	queries   []recordedQuery
	begins    int
	commits   int
	rollbacks int
	execFn    func(query string, args []driver.NamedValue, inTx bool) (driver.Result, error)
	queryFn   func(query string, args []driver.NamedValue, inTx bool) (driver.Rows, error)
}

func newMockSQLDB(t *testing.T, state *mockDBState) *sql.DB {
	t.Helper()
	db := sql.OpenDB(&mockConnector{state: state})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type mockConnector struct {
	state *mockDBState
}

func (c *mockConnector) Connect(context.Context) (driver.Conn, error) {
	return &mockConn{state: c.state}, nil
}

func (c *mockConnector) Driver() driver.Driver { return nil }

type mockConn struct {
	state *mockDBState
	inTx  bool
}

func (c *mockConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *mockConn) Close() error                        { return nil }
func (c *mockConn) Begin() (driver.Tx, error) {
	c.state.mu.Lock()
	c.state.begins++
	c.state.mu.Unlock()
	c.inTx = true
	return &mockTx{conn: c}, nil
}
func (c *mockConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.state.mu.Lock()
	c.state.begins++
	c.state.mu.Unlock()
	c.inTx = true
	return &mockTx{conn: c}, nil
}

func (c *mockConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, recordedQuery{query: query, args: args, inTx: c.inTx})
	fn := c.state.execFn
	c.state.mu.Unlock()
	if fn != nil {
		return fn(query, args, c.inTx)
	}
	return driver.RowsAffected(1), nil
}

func (c *mockConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, recordedQuery{query: query, args: args, inTx: c.inTx})
	fn := c.state.queryFn
	c.state.mu.Unlock()
	if fn != nil {
		return fn(query, args, c.inTx)
	}
	if strings.Contains(query, "GET_LOCK") || strings.Contains(query, "RELEASE_LOCK") {
		return &mockRows{cols: []string{"ok"}, data: [][]driver.Value{{int64(1)}}}, nil
	}
	return &mockRows{}, nil
}

type mockTx struct {
	conn *mockConn
}

func (t *mockTx) Commit() error {
	t.conn.inTx = false
	t.conn.state.mu.Lock()
	t.conn.state.commits++
	t.conn.state.mu.Unlock()
	return nil
}

func (t *mockTx) Rollback() error {
	t.conn.inTx = false
	t.conn.state.mu.Lock()
	t.conn.state.rollbacks++
	t.conn.state.mu.Unlock()
	return nil
}

type mockRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *mockRows) Columns() []string { return r.cols }
func (r *mockRows) Close() error      { return nil }
func (r *mockRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func TestNewValidationAndTablePrefix(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, ErrNilDB) {
		t.Fatalf("expected ErrNilDB, got %v", err)
	}

	db := newMockSQLDB(t, &mockDBState{})
	if _, err := New(db, WithTablePrefix("bad-prefix")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier, got %v", err)
	}
	if _, err := New(db, WithTablePrefix("a23456789012345678901")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for >20 byte prefix, got %v", err)
	}

	store, err := New(db, WithTablePrefix("orders"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := store.tableName("fsm_instances"); got != "`orders_fsm_instances`" {
		t.Fatalf("unexpected tableName: %s", got)
	}
	if got := store.tableName("fsm_transitions"); got != "`orders_fsm_transitions`" {
		t.Fatalf("unexpected tableName: %s", got)
	}

	storeWithUnderscore, err := New(db, WithTablePrefix("orders_"))
	if err != nil {
		t.Fatalf("New with underscore: %v", err)
	}
	if got := storeWithUnderscore.tableName("fsm_instances"); got != "`orders_fsm_instances`" {
		t.Fatalf("unexpected tableName with trailing underscore: %s", got)
	}
}

func TestWithTxExtractor(t *testing.T) {
	state := &mockDBState{}
	db := newMockSQLDB(t, state)

	type customKey struct{}
	store, err := New(db, WithTxExtractor(func(ctx context.Context) core.DBTX {
		if tx, ok := ctx.Value(customKey{}).(core.DBTX); ok {
			return tx
		}
		return nil
	}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	ctx := context.WithValue(context.Background(), customKey{}, tx)
	if got := store.txOrNil(ctx); got == nil {
		t.Fatal("expected custom TxExtractor to return active tx")
	}
	if got := store.txOrDB(context.Background()); got != db {
		t.Fatal("expected txOrDB to fall back to db when ctx has no tx")
	}
}

func TestMigrateSplitsStatementsAndAppliesPrefix(t *testing.T) {
	t.Run("with prefix", func(t *testing.T) {
		state := &mockDBState{}
		db := newMockSQLDB(t, state)
		store, err := New(db, WithTablePrefix("orders_"))
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		if err := store.Migrate(context.Background()); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if len(state.queries) != 5 {
			t.Fatalf("expected GET_LOCK + 3 DDL + RELEASE_LOCK queries, got %d: %+v", len(state.queries), state.queries)
		}
		if !strings.Contains(state.queries[0].query, "GET_LOCK") || !strings.Contains(state.queries[4].query, "RELEASE_LOCK") {
			t.Fatalf("expected GET_LOCK/RELEASE_LOCK around migration: %+v", state.queries)
		}
		if !strings.Contains(state.queries[1].query, "EXISTS `orders_fsm_instances` ") {
			t.Fatalf("expected prefixed fsm_instances table, got: %s", state.queries[1].query)
		}
		if !strings.Contains(state.queries[2].query, "EXISTS `orders_fsm_transitions` ") {
			t.Fatalf("expected prefixed fsm_transitions table, got: %s", state.queries[2].query)
		}
		if !strings.Contains(state.queries[2].query, "`orders_idx_fsm_transitions_created`") {
			t.Fatalf("expected prefixed created index, got: %s", state.queries[2].query)
		}
		if !strings.Contains(state.queries[3].query, "ON `orders_fsm_transitions` ") || !strings.Contains(state.queries[3].query, "`orders_idx_fsm_transitions_entity_id`") {
			t.Fatalf("expected prefixed entity_id index, got: %s", state.queries[3].query)
		}
	})

	t.Run("without prefix", func(t *testing.T) {
		state := &mockDBState{}
		db := newMockSQLDB(t, state)
		store, err := New(db)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		if err := store.Migrate(context.Background()); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if len(state.queries) != 5 {
			t.Fatalf("expected GET_LOCK + 3 DDL + RELEASE_LOCK queries, got %d", len(state.queries))
		}
		if !strings.Contains(state.queries[1].query, "EXISTS `fsm_instances` ") {
			t.Fatalf("expected fsm_instances table, got: %s", state.queries[1].query)
		}
		if !strings.Contains(state.queries[2].query, "EXISTS `fsm_transitions` ") {
			t.Fatalf("expected fsm_transitions table, got: %s", state.queries[2].query)
		}
	})

	t.Run("comment and quote aware splitter", func(t *testing.T) {
		stmts := splitStatements(`
			-- comment ; ignored
			# hash comment ; ignored
			/* block ; comment */
			SELECT 'a;b''c\;d' AS ` + "`col;name`" + `;
			SELECT "x;y" FROM t;
			-- trailing only
		`)
		if len(stmts) != 2 {
			t.Fatalf("expected 2 split statements, got %d: %#v", len(stmts), stmts)
		}
	})
}

type fakeMySQLError struct {
	Number   uint16
	SQLState [5]byte
	Message  string
}

func (e *fakeMySQLError) Error() string {
	return "Error " + string(rune('0')) + ": " + e.Message
}

func TestFSMCreateAndConflict(t *testing.T) {
	now := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	calls := 0
	state := &mockDBState{
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			if strings.Contains(query, "INSERT IGNORE") {
				t.Fatalf("must use plain INSERT instead of INSERT IGNORE: %s", query)
			}
			if !strings.Contains(query, "INSERT INTO `fsm_instances`") {
				t.Fatalf("expected quoted INSERT INTO `fsm_instances`, got: %s", query)
			}
			calls++
			switch calls {
			case 1:
				return driver.RowsAffected(1), nil
			case 2:
				return nil, &fakeMySQLError{Number: 1062, SQLState: [5]byte{'2', '3', '0', '0', '0'}, Message: "Duplicate entry"}
			default:
				return nil, &fakeMySQLError{Number: 1406, SQLState: [5]byte{'2', '2', '0', '0', '1'}, Message: "Data too long"}
			}
		},
	}

	db := newMockSQLDB(t, state)
	store, err := New(db)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	fsm := store.FSM()

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	inst := core.Instance{
		EntityType:   "order",
		EntityID:     "ord-1",
		CurrentState: "pending",
		Version:      1,
		Metadata:     map[string]string{"tier": "vip"},
		CreatedAt:    now,
		UpdatedAt:    now,
	}

	if err := fsm.Create(core.WithTx(context.Background(), tx), inst); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !state.queries[0].inTx {
		t.Fatal("expected Create to run inside context tx")
	}

	err = fsm.Create(context.Background(), inst)
	if !errors.Is(err, core.ErrEntityAlreadyExists) {
		t.Fatalf("expected ErrEntityAlreadyExists on 1062, got %v", err)
	}

	// Non-1062 validation errors (e.g., 1406 Data too long) must NOT be mapped to ErrEntityAlreadyExists.
	err = fsm.Create(context.Background(), inst)
	if err == nil || errors.Is(err, core.ErrEntityAlreadyExists) {
		t.Fatalf("expected strict validation error propagated, got %v", err)
	}

	// Non-1062 structured error whose message embeds ": Error 1062 (23000):" must NOT match.
	spoofed := &fakeMySQLError{
		Number:   1406,
		SQLState: [5]byte{'2', '2', '0', '0', '1'},
		Message:  "wrapped detail: Error 1062 (23000): Duplicate entry",
	}
	if isDuplicateKeyError(spoofed) {
		t.Fatalf("expected non-1062 structured error not to match duplicate key: %v", spoofed)
	}
}

func TestFSMLoad(t *testing.T) {
	created := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)
	updated := created.Add(5 * time.Minute)

	t.Run("success with tx", func(t *testing.T) {
		state := &mockDBState{
			queryFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if !inTx {
					t.Fatal("expected Load to run inside context tx")
				}
				if !strings.Contains(query, "FROM `fsm_instances`") {
					t.Fatalf("unexpected query: %s", query)
				}
				return &mockRows{
					cols: []string{"entity_type", "entity_id", "current_state", "version", "metadata", "created_at", "updated_at"},
					data: [][]driver.Value{{
						"order", "ord-1", "paid", int64(2), []byte(`{"currency":"USD"}`), created, updated,
					}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		tx, err := db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		inst, err := store.FSM().Load(core.WithTx(context.Background(), tx), "order", "ord-1")
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if inst.CurrentState != "paid" || inst.Version != 2 || inst.Metadata["currency"] != "USD" {
			t.Fatalf("unexpected instance: %+v", inst)
		}
		if !inst.CreatedAt.Equal(created) || !inst.UpdatedAt.Equal(updated) {
			t.Fatalf("unexpected timestamps: created=%v updated=%v", inst.CreatedAt, inst.UpdatedAt)
		}
	})

	t.Run("not found", func(t *testing.T) {
		state := &mockDBState{
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				return &mockRows{
					cols: []string{"entity_type", "entity_id", "current_state", "version", "metadata", "created_at", "updated_at"},
				}, nil
			},
		}
		db := newMockSQLDB(t, state)
		store, _ := New(db)

		_, err := store.FSM().Load(context.Background(), "order", "missing")
		if !errors.Is(err, core.ErrEntityNotFound) {
			t.Fatalf("expected ErrEntityNotFound, got %v", err)
		}
	})
}

func TestFSMTransition(t *testing.T) {
	created := time.Date(2026, 12, 27, 4, 0, 0, 0, time.UTC)
	now := created.Add(10 * time.Minute)

	t.Run("optimistic lock success preserves metadata and runs txHook in tx", func(t *testing.T) {
		state := &mockDBState{
			execFn: func(query string, args []driver.NamedValue, inTx bool) (driver.Result, error) {
				if !inTx {
					t.Fatalf("expected query to run in tx: %s", query)
				}
				if strings.Contains(query, "UPDATE `fsm_instances`") {
					if strings.Contains(query, "metadata = ?") {
						t.Fatalf("did not expect metadata update when UpdateInstanceMetadata is false: %s", query)
					}
					if !strings.Contains(query, "AND current_state = ?") {
						t.Fatalf("expected current_state check in UPDATE: %s", query)
					}
					if len(args) != 6 {
						t.Fatalf("expected 6 args for update without metadata, got %d", len(args))
					}
				}
				return driver.RowsAffected(1), nil
			},
			queryFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if !inTx {
					t.Fatalf("expected SELECT to run in tx: %s", query)
				}
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{"tier":"gold"}`), created}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		var hookCalled bool
		var hookHasTx bool
		var hookRec core.TransitionRecord
		trRes, err := store.FSM().Transition(context.Background(), core.TransitionRequest{
			TransitionID:       "tr-1",
			EntityType:         "order",
			EntityID:           "ord-1",
			FromState:          "pending",
			Event:              "pay",
			ToState:            "paid",
			ExpectedVersion:    1,
			Actor:              "user-9",
			Reason:             "checkout",
			TransitionMetadata: map[string]string{"gateway": "stripe"},
			Now:                now,
		}, func(ctx context.Context, r core.TransitionRecord) error {
			hookCalled = true
			_, hookHasTx = core.TxFromContext(ctx)
			hookRec = r
			return nil
		})
		if err != nil {
			t.Fatalf("Transition: %v", err)
		}
		if !trRes.Committed {
			t.Fatal("expected Committed=true for owned tx")
		}
		inst, rec := trRes.Instance, trRes.Record
		if !hookCalled || !hookHasTx {
			t.Fatalf("expected txHook called with tx in ctx, called=%v hasTx=%v", hookCalled, hookHasTx)
		}
		if hookRec.Version != 2 || rec.Version != 2 || inst.Version != 2 {
			t.Fatalf("expected version 2 everywhere, got inst=%d rec=%d hook=%d", inst.Version, rec.Version, hookRec.Version)
		}
		if inst.CurrentState != "paid" || inst.Metadata["tier"] != "gold" || !inst.CreatedAt.Equal(created) || !inst.UpdatedAt.Equal(now) {
			t.Fatalf("unexpected updated instance: %+v", inst)
		}
		if state.begins != 1 || state.commits != 1 || state.rollbacks != 0 {
			t.Fatalf("expected 1 begin, 1 commit, 0 rollbacks; got begins=%d commits=%d rollbacks=%d", state.begins, state.commits, state.rollbacks)
		}
	})

	t.Run("updates instance metadata when requested", func(t *testing.T) {
		var sawMetadataUpdate bool
		state := &mockDBState{
			execFn: func(query string, args []driver.NamedValue, _ bool) (driver.Result, error) {
				if strings.Contains(query, "UPDATE `fsm_instances`") {
					if !strings.Contains(query, "metadata = ?") || !strings.Contains(query, "AND current_state = ?") || len(args) != 7 {
						t.Fatalf("expected metadata update + current_state check with 7 args, got %d args in %s", len(args), query)
					}
					sawMetadataUpdate = true
				}
				return driver.RowsAffected(1), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{"paid":"true"}`), created}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		trRes, err := store.FSM().Transition(context.Background(), core.TransitionRequest{
			TransitionID:           "tr-2",
			EntityType:             "order",
			EntityID:               "ord-1",
			FromState:              "pending",
			Event:                  "pay",
			ToState:                "paid",
			ExpectedVersion:        1,
			InstanceMetadata:       map[string]string{"paid": "true"},
			UpdateInstanceMetadata: true,
			Now:                    now,
		}, nil)
		if err != nil {
			t.Fatalf("Transition: %v", err)
		}
		inst := trRes.Instance
		if !sawMetadataUpdate {
			t.Fatal("expected UPDATE to include metadata = ?")
		}
		if inst.Metadata["paid"] != "true" {
			t.Fatalf("expected updated metadata, got %+v", inst.Metadata)
		}
	})

	t.Run("version conflict when row exists", func(t *testing.T) {
		state := &mockDBState{
			execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				if strings.Contains(query, "INSERT INTO") {
					t.Fatal("did not expect INSERT INTO fsm_transitions on version conflict")
				}
				return driver.RowsAffected(0), nil
			},
			queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				if !strings.Contains(query, "SELECT 1") {
					t.Fatalf("expected existence check SELECT 1, got: %s", query)
				}
				return &mockRows{
					cols: []string{"1"},
					data: [][]driver.Value{{int64(1)}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		var hookCalled bool
		_, err := store.FSM().Transition(context.Background(), core.TransitionRequest{
			TransitionID:    "tr-conflict",
			EntityType:      "order",
			EntityID:        "ord-1",
			FromState:       "pending",
			Event:           "pay",
			ToState:         "paid",
			ExpectedVersion: 1,
			Now:             now,
		}, func(context.Context, core.TransitionRecord) error {
			hookCalled = true
			return nil
		})
		if !errors.Is(err, core.ErrVersionConflict) {
			t.Fatalf("expected ErrVersionConflict, got %v", err)
		}
		if hookCalled {
			t.Fatal("did not expect txHook to run on version conflict")
		}
		if state.commits != 0 || state.rollbacks != 1 {
			t.Fatalf("expected rollback without commit, got commits=%d rollbacks=%d", state.commits, state.rollbacks)
		}
	})

	t.Run("entity not found when row absent", func(t *testing.T) {
		state := &mockDBState{
			execFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				return driver.RowsAffected(0), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				return &mockRows{cols: []string{"1"}}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		var hookCalled bool
		_, err := store.FSM().Transition(context.Background(), core.TransitionRequest{
			TransitionID:    "tr-missing",
			EntityType:      "order",
			EntityID:        "ord-missing",
			FromState:       "pending",
			Event:           "pay",
			ToState:         "paid",
			ExpectedVersion: 1,
			Now:             now,
		}, func(context.Context, core.TransitionRecord) error {
			hookCalled = true
			return nil
		})
		if !errors.Is(err, core.ErrEntityNotFound) {
			t.Fatalf("expected ErrEntityNotFound, got %v", err)
		}
		if hookCalled {
			t.Fatal("did not expect txHook to run when entity missing")
		}
		if state.commits != 0 || state.rollbacks != 1 {
			t.Fatalf("expected rollback without commit, got commits=%d rollbacks=%d", state.commits, state.rollbacks)
		}
	})

	t.Run("txHook error rolls back transaction", func(t *testing.T) {
		hookErr := errors.New("outbox publish failed")
		state := &mockDBState{
			execFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				return driver.RowsAffected(1), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{}`), created}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		_, err := store.FSM().Transition(context.Background(), core.TransitionRequest{
			TransitionID:    "tr-hook-err",
			EntityType:      "order",
			EntityID:        "ord-1",
			FromState:       "pending",
			Event:           "pay",
			ToState:         "paid",
			ExpectedVersion: 1,
			Now:             now,
		}, func(context.Context, core.TransitionRecord) error {
			return hookErr
		})
		if !errors.Is(err, hookErr) {
			t.Fatalf("expected hookErr, got %v", err)
		}
		if state.commits != 0 || state.rollbacks != 1 {
			t.Fatalf("expected rollback without commit, got commits=%d rollbacks=%d", state.commits, state.rollbacks)
		}
	})

	t.Run("external core.WithTx reuses caller transaction", func(t *testing.T) {
		state := &mockDBState{
			execFn: func(_ string, _ []driver.NamedValue, inTx bool) (driver.Result, error) {
				if !inTx {
					t.Fatal("expected external tx on ExecContext")
				}
				return driver.RowsAffected(1), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if !inTx {
					t.Fatal("expected external tx on QueryRowContext")
				}
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{}`), created}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		extTx, err := db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}

		var hookCtxHasTx bool
		trRes, err := store.FSM().Transition(core.WithTx(context.Background(), extTx), core.TransitionRequest{
			TransitionID:    "tr-ext",
			EntityType:      "order",
			EntityID:        "ord-1",
			FromState:       "pending",
			Event:           "pay",
			ToState:         "paid",
			ExpectedVersion: 1,
			Now:             now,
		}, func(ctx context.Context, _ core.TransitionRecord) error {
			gotTx, ok := core.TxFromContext(ctx)
			hookCtxHasTx = ok && gotTx == extTx
			return nil
		})
		if err != nil {
			t.Fatalf("Transition: %v", err)
		}
		if trRes.Committed {
			t.Fatal("expected Committed=false for external tx")
		}
		if !hookCtxHasTx {
			t.Fatal("expected hookCtx to retain external tx")
		}
		if state.begins != 1 || state.commits != 0 || state.rollbacks != 0 {
			t.Fatalf("expected Transition not to begin/commit/rollback external tx; begins=%d commits=%d rollbacks=%d", state.begins, state.commits, state.rollbacks)
		}
		if err := extTx.Commit(); err != nil {
			t.Fatalf("extTx.Commit: %v", err)
		}
	})
}

func TestFSMAudit(t *testing.T) {
	now := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	cols := []string{"id", "entity_type", "entity_id", "from_state", "event", "to_state", "version", "actor", "reason", "metadata", "created_at"}

	t.Run("default query", func(t *testing.T) {
		state := &mockDBState{
			queryFn: func(query string, args []driver.NamedValue, _ bool) (driver.Rows, error) {
				if strings.Contains(query, "WHERE") {
					t.Fatalf("did not expect WHERE clause: %s", query)
				}
				if !strings.Contains(query, "ORDER BY created_at ASC, id ASC") {
					t.Fatalf("expected created_at ASC, id ASC ordering, got: %s", query)
				}
				if !strings.Contains(query, "LIMIT ?") || strings.Contains(query, "OFFSET ?") {
					t.Fatalf("expected LIMIT without OFFSET, got: %s", query)
				}
				if len(args) != 1 || args[0].Value != int64(DefaultAuditLimit) {
					t.Fatalf("expected default limit %d, got %+v", DefaultAuditLimit, args)
				}
				return &mockRows{cols: cols}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		recs, err := store.FSM().Audit(context.Background(), core.AuditQuery{})
		if err != nil {
			t.Fatalf("Audit: %v", err)
		}
		if len(recs) != 0 {
			t.Fatalf("expected 0 records, got %d", len(recs))
		}
	})

	t.Run("filtered descending with pagination and tx", func(t *testing.T) {
		state := &mockDBState{
			queryFn: func(query string, args []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if !inTx {
					t.Fatal("expected Audit to run inside context tx")
				}
				if !strings.Contains(query, "WHERE entity_type = ? AND entity_id = ? AND version > ?") {
					t.Fatalf("unexpected WHERE clause: %s", query)
				}
				if !strings.Contains(query, "ORDER BY version DESC") {
					t.Fatalf("expected version DESC ordering, got: %s", query)
				}
				if !strings.Contains(query, "LIMIT ? OFFSET ?") {
					t.Fatalf("expected LIMIT and OFFSET, got: %s", query)
				}
				if len(args) != 5 {
					t.Fatalf("expected 5 args, got %d: %+v", len(args), args)
				}
				if args[0].Value != "order" || args[1].Value != "ord-1" || args[2].Value != int64(1) || args[3].Value != int64(25) || args[4].Value != int64(5) {
					t.Fatalf("unexpected query args: %+v", args)
				}
				return &mockRows{
					cols: cols,
					data: [][]driver.Value{{
						"tr-3", "order", "ord-1", "paid", "ship", "shipped", int64(3), "ops", "dispatched", []byte(`{"carrier":"dhl"}`), now,
					}},
				}, nil
			},
		}

		db := newMockSQLDB(t, state)
		store, _ := New(db)

		tx, err := db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		recs, err := store.FSM().Audit(core.WithTx(context.Background(), tx), core.AuditQuery{
			EntityType:   "order",
			EntityID:     "ord-1",
			AfterVersion: 1,
			Limit:        25,
			Offset:       5,
			Descending:   true,
		})
		if err != nil {
			t.Fatalf("Audit: %v", err)
		}
		if len(recs) != 1 {
			t.Fatalf("expected 1 record, got %d", len(recs))
		}
		if recs[0].ID != "tr-3" || recs[0].Version != 3 || recs[0].Metadata["carrier"] != "dhl" || !recs[0].CreatedAt.Equal(now) {
			t.Fatalf("unexpected audit record: %+v", recs[0])
		}
	})

	t.Run("clamps limit at core.MaxAuditLimit", func(t *testing.T) {
		var gotLimit any
		state := &mockDBState{
			queryFn: func(_ string, args []driver.NamedValue, _ bool) (driver.Rows, error) {
				if len(args) > 0 {
					gotLimit = args[len(args)-1].Value
				}
				return &mockRows{cols: cols}, nil
			},
		}
		db := newMockSQLDB(t, state)
		store, _ := New(db)
		if _, err := store.FSM().Audit(context.Background(), core.AuditQuery{Limit: core.MaxAuditLimit + 500}); err != nil {
			t.Fatalf("Audit max limit: %v", err)
		}
		if gotLimit != int64(core.MaxAuditLimit) {
			t.Fatalf("expected clamped limit %d, got %v", core.MaxAuditLimit, gotLimit)
		}
	})
}

func TestOwnedTxPreservedWithCustomExtractorAndExternalSavepointRollback(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	created := now.Add(-time.Hour)

	t.Run("custom WithTxExtractor still sees ownedTx inside txHook", func(t *testing.T) {
		var sawLoadInTx bool
		state := &mockDBState{
			execFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				return driver.RowsAffected(1), nil
			},
			queryFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if strings.Contains(query, "SELECT entity_type") {
					sawLoadInTx = inTx
					return &mockRows{
						cols: []string{"entity_type", "entity_id", "current_state", "version", "metadata", "created_at", "updated_at"},
						data: [][]driver.Value{{"order", "ord-1", "paid", int64(2), []byte(`{}`), created, now}},
					}, nil
				}
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{}`), created}},
				}, nil
			},
		}
		db := newMockSQLDB(t, state)
		st, err := New(db, WithTxExtractor(func(context.Context) core.DBTX { return nil }))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		_, err = st.FSM().Transition(context.Background(), core.TransitionRequest{
			TransitionID: "tr-owned", EntityType: "order", EntityID: "ord-1",
			FromState: "pending", Event: "pay", ToState: "paid", ExpectedVersion: 1, Now: now,
		}, func(hookCtx context.Context, _ core.TransitionRecord) error {
			_, loadErr := st.FSM().Load(hookCtx, "order", "ord-1")
			return loadErr
		})
		if err != nil {
			t.Fatalf("Transition: %v", err)
		}
		if !sawLoadInTx {
			t.Fatal("expected Load inside txHook with custom extractor to run inside ownedTx")
		}
	})

	t.Run("external tx rolls back savepoint on txHook error", func(t *testing.T) {
		state := &mockDBState{
			execFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
				return driver.RowsAffected(1), nil
			},
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{}`), created}},
				}, nil
			},
		}
		db := newMockSQLDB(t, state)
		st, _ := New(db)
		extTx, err := db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = extTx.Rollback() }()

		hookErr := errors.New("boom")
		_, err = st.FSM().Transition(core.WithTx(context.Background(), extTx), core.TransitionRequest{
			TransitionID: "tr-sp", EntityType: "order", EntityID: "ord-1",
			FromState: "pending", Event: "pay", ToState: "paid", ExpectedVersion: 1, Now: now,
		}, func(context.Context, core.TransitionRecord) error { return hookErr })
		if !errors.Is(err, hookErr) {
			t.Fatalf("expected hookErr, got %v", err)
		}
		var sawSP, sawRB, sawRel bool
		for _, q := range state.queries {
			switch {
			case strings.HasPrefix(q.query, "SAVEPOINT "):
				sawSP = true
			case strings.HasPrefix(q.query, "ROLLBACK TO SAVEPOINT "):
				sawRB = true
			case strings.HasPrefix(q.query, "RELEASE SAVEPOINT "):
				sawRel = true
			}
		}
		if !sawSP || !sawRB || !sawRel {
			t.Fatalf("expected SAVEPOINT/ROLLBACK/RELEASE, got sp=%v rb=%v rel=%v", sawSP, sawRB, sawRel)
		}
	})
}
