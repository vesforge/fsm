package postgres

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
	mu          sync.Mutex
	queries     []recordedQuery
	txCommits   int
	txRollbacks int
	execFn      func(query string, args []driver.NamedValue, inTx bool) (driver.Result, error)
	queryFn     func(query string, args []driver.NamedValue, inTx bool) (driver.Rows, error)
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
	c.inTx = true
	return &mockTx{conn: c}, nil
}
func (c *mockConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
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
	return &mockRows{}, nil
}

type mockTx struct {
	conn *mockConn
}

func (t *mockTx) Commit() error {
	t.conn.inTx = false
	t.conn.state.mu.Lock()
	t.conn.state.txCommits++
	t.conn.state.mu.Unlock()
	return nil
}

func (t *mockTx) Rollback() error {
	t.conn.inTx = false
	t.conn.state.mu.Lock()
	t.conn.state.txRollbacks++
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

func TestNewValidationAndTableNames(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, ErrNilDB) {
		t.Fatalf("expected ErrNilDB, got %v", err)
	}

	db := newMockSQLDB(t, &mockDBState{})
	if _, err := New(db, WithSchema("bad;schema")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for schema, got %v", err)
	}
	if _, err := New(db, WithTablePrefix("bad-prefix")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for prefix, got %v", err)
	}
	if _, err := New(db, WithTablePrefix("a23456789012345678901")); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected ErrInvalidIdentifier for >20 byte prefix, got %v", err)
	}

	store, err := New(db, WithSchema("orders"), WithTablePrefix("ord"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := store.tableName("fsm_instances"); got != `"orders"."ord_fsm_instances"` {
		t.Fatalf("unexpected tableName: %s", got)
	}
	if got := store.tableName("fsm_transitions"); got != `"orders"."ord_fsm_transitions"` {
		t.Fatalf("unexpected tableName: %s", got)
	}

	customCalled := false
	customStore, err := New(db, WithTxExtractor(func(context.Context) core.DBTX {
		customCalled = true
		return nil
	}))
	if err != nil {
		t.Fatalf("New with custom txExtractor: %v", err)
	}
	if got := customStore.txOrDB(context.Background()); got != db || !customCalled {
		t.Fatalf("expected custom txExtractor to be invoked and fall back to db")
	}
}

func TestMigrateRewritesSchemaAndPrefix(t *testing.T) {
	state := &mockDBState{}
	db := newMockSQLDB(t, state)
	store, err := New(db, WithSchema("orders"), WithTablePrefix("ord_"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if len(state.queries) < 3 {
		t.Fatalf("expected schema + split migration queries, got %d", len(state.queries))
	}
	if !strings.Contains(state.queries[1].query, `CREATE SCHEMA IF NOT EXISTS "orders"`) {
		t.Fatalf("unexpected schema query: %s", state.queries[0].query)
	}
	var combined strings.Builder
	if !strings.Contains(state.queries[0].query, "pg_advisory_lock") || !strings.Contains(state.queries[len(state.queries)-1].query, "pg_advisory_unlock") {
		t.Fatalf("expected advisory lock/unlock around migration: %+v", state.queries)
	}
	for _, q := range state.queries[2 : len(state.queries)-1] {
		combined.WriteString(q.query)
		combined.WriteByte('\n')
	}
	mig := combined.String()
	for _, want := range []string{
		`"orders"."ord_fsm_instances"`,
		`"orders"."ord_fsm_transitions"`,
		`"ord_idx_fsm_instances_state"`,
		`"ord_idx_fsm_transitions_entity_created"`,
		`"ord_idx_fsm_transitions_created"`,
		`"ord_uq_fsm_transitions_entity_version"`,
		`"ord_idx_fsm_transitions_entity_id"`,
	} {
		if !strings.Contains(mig, want) {
			t.Fatalf("expected %q in rewritten migration, got:\n%s", want, mig)
		}
	}
	if strings.Contains(mig, `"orders"."ord_idx_`) || strings.Contains(mig, `"orders"."ord_uq_`) {
		t.Fatalf("index/constraint names must not include schema prefix in postgres:\n%s", mig)
	}

	// Verify comment/string/dollar-quote aware SQL splitter.
	split := splitStatements(`
		-- comment with ; semicolon
		/* nested /* ; */ comment */
		CREATE FUNCTION f() RETURNS void AS $body$ BEGIN PERFORM 'a;b'; END; $body$ LANGUAGE plpgsql;
		SELECT 'it''s;ok' AS "col;name";
		-- trailing comment only
	`)
	if len(split) != 2 {
		t.Fatalf("expected 2 split statements, got %d: %#v", len(split), split)
	}
}

func TestCreateSuccessAndConflict(t *testing.T) {
	calls := 0
	state := &mockDBState{
		execFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
			if !strings.Contains(query, "ON CONFLICT (entity_type, entity_id) DO NOTHING") {
				t.Fatalf("expected ON CONFLICT DO NOTHING in Create query: %s", query)
			}
			calls++
			if calls == 1 {
				return driver.RowsAffected(1), nil
			}
			return driver.RowsAffected(0), nil
		},
	}

	db := newMockSQLDB(t, state)
	store, err := New(db)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	now := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	inst := core.Instance{
		EntityType:   "order",
		EntityID:     "ord-1",
		CurrentState: "pending",
		Version:      1,
		Metadata:     map[string]string{"tenant": "acme"},
		CreatedAt:    now,
		UpdatedAt:    now,
	}

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := store.FSM().Create(core.WithTx(context.Background(), tx), inst); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !state.queries[0].inTx {
		t.Fatal("expected Create to use active transaction from context")
	}

	if err := store.FSM().Create(context.Background(), inst); !errors.Is(err, core.ErrEntityAlreadyExists) {
		t.Fatalf("expected ErrEntityAlreadyExists, got %v", err)
	}
}

func TestLoadSuccessAndNotFound(t *testing.T) {
	now := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	found := true
	state := &mockDBState{
		queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
			if !found {
				return &mockRows{cols: []string{"entity_type", "entity_id", "current_state", "version", "metadata", "created_at", "updated_at"}}, nil
			}
			return &mockRows{
				cols: []string{"entity_type", "entity_id", "current_state", "version", "metadata", "created_at", "updated_at"},
				data: [][]driver.Value{
					{"order", "ord-1", "paid", int64(2), []byte(`{"tier":"pro"}`), now, now.Add(time.Minute)},
				},
			}, nil
		},
	}

	db := newMockSQLDB(t, state)
	store, err := New(db)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	inst, err := store.FSM().Load(context.Background(), "order", "ord-1")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if inst.CurrentState != "paid" || inst.Version != 2 || inst.Metadata["tier"] != "pro" {
		t.Fatalf("unexpected loaded instance: %+v", inst)
	}

	found = false
	if _, err := store.FSM().Load(context.Background(), "order", "missing"); !errors.Is(err, core.ErrEntityNotFound) {
		t.Fatalf("expected ErrEntityNotFound, got %v", err)
	}
}

func TestTransitionOptimisticLockAndHooks(t *testing.T) {
	now := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	created := now.Add(-time.Hour)

	t.Run("success commits owned tx and invokes txHook with tx in context", func(t *testing.T) {
		state := &mockDBState{
			queryFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if !inTx {
					t.Fatal("expected UPDATE RETURNING to run inside transaction")
				}
				if !strings.Contains(query, "RETURNING metadata, created_at") {
					t.Fatalf("unexpected query: %s", query)
				}
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{"tier":"pro"}`), created}},
				}, nil
			},
		}
		db := newMockSQLDB(t, state)
		store, _ := New(db)

		var hookSawTx bool
		var hookRec core.TransitionRecord
		trRes, err := store.FSM().Transition(context.Background(), core.TransitionRequest{
			TransitionID:       "tr-1",
			EntityType:         "order",
			EntityID:           "ord-1",
			FromState:          "pending",
			Event:              "pay",
			ToState:            "paid",
			ExpectedVersion:    1,
			Actor:              "user-1",
			Reason:             "checkout",
			TransitionMetadata: map[string]string{"gateway": "stripe"},
			Now:                now,
		}, func(ctx context.Context, r core.TransitionRecord) error {
			_, hookSawTx = core.TxFromContext(ctx)
			hookRec = r
			return nil
		})
		if err != nil {
			t.Fatalf("Transition: %v", err)
		}
		if !trRes.Committed {
			t.Fatal("expected Committed=true for owned transaction")
		}
		inst, rec := trRes.Instance, trRes.Record
		if !hookSawTx {
			t.Fatal("expected txHook context to carry active transaction")
		}
		if state.txCommits != 1 || state.txRollbacks != 0 {
			t.Fatalf("expected 1 commit and 0 rollbacks, got commits=%d rollbacks=%d", state.txCommits, state.txRollbacks)
		}
		if inst.Version != 2 || inst.CurrentState != "paid" || inst.Metadata["tier"] != "pro" || !inst.CreatedAt.Equal(created) {
			t.Fatalf("unexpected updated instance: %+v", inst)
		}
		if rec.Version != 2 || hookRec.Version != 2 || rec.Metadata["gateway"] != "stripe" {
			t.Fatalf("unexpected transition record: rec=%+v hookRec=%+v", rec, hookRec)
		}
		if len(state.queries) != 2 || !state.queries[1].inTx || !strings.Contains(state.queries[1].query, `INSERT INTO "fsm_transitions"`) {
			t.Fatalf("expected second query to insert into fsm_transitions inside tx, got %+v", state.queries)
		}
		if !strings.Contains(state.queries[0].query, "AND current_state = $6") {
			t.Fatalf("expected current_state check in UPDATE query, got %s", state.queries[0].query)
		}
	})

	t.Run("txHook error rolls back owned tx", func(t *testing.T) {
		hookErr := errors.New("outbox failure")
		state := &mockDBState{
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
			TransitionID:    "tr-2",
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
		if state.txCommits != 0 || state.txRollbacks != 1 {
			t.Fatalf("expected 0 commits and 1 rollback, got commits=%d rollbacks=%d", state.txCommits, state.txRollbacks)
		}
	})

	t.Run("version conflict vs entity not found", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			exists  bool
			wantErr error
		}{
			{name: "version conflict", exists: true, wantErr: core.ErrVersionConflict},
			{name: "entity not found", exists: false, wantErr: core.ErrEntityNotFound},
		} {
			t.Run(tc.name, func(t *testing.T) {
				state := &mockDBState{
					queryFn: func(query string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
						if strings.Contains(query, "SELECT 1 FROM") {
							if tc.exists {
								return &mockRows{cols: []string{"exists"}, data: [][]driver.Value{{int64(1)}}}, nil
							}
							return &mockRows{cols: []string{"exists"}}, nil
						}
						return &mockRows{cols: []string{"metadata", "created_at"}}, nil
					},
				}
				db := newMockSQLDB(t, state)
				store, _ := New(db)

				hookCalled := false
				_, err := store.FSM().Transition(context.Background(), core.TransitionRequest{
					TransitionID:    "tr-3",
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
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected %v, got %v", tc.wantErr, err)
				}
				if hookCalled {
					t.Fatal("txHook must not be called when optimistic lock fails")
				}
			})
		}
	})

	t.Run("participates in external core.WithTx without committing or rolling back", func(t *testing.T) {
		state := &mockDBState{
			queryFn: func(_ string, _ []driver.NamedValue, _ bool) (driver.Rows, error) {
				return &mockRows{
					cols: []string{"metadata", "created_at"},
					data: [][]driver.Value{{[]byte(`{"k":"v"}`), created}},
				}, nil
			},
		}
		db := newMockSQLDB(t, state)
		store, _ := New(db)

		extTx, err := db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = extTx.Rollback() }()

		txCtx := core.WithTx(context.Background(), extTx)
		var hookSawTx bool
		trRes, err := store.FSM().Transition(txCtx, core.TransitionRequest{
			TransitionID:           "tr-4",
			EntityType:             "order",
			EntityID:               "ord-1",
			FromState:              "pending",
			Event:                  "pay",
			ToState:                "paid",
			ExpectedVersion:        1,
			InstanceMetadata:       map[string]string{"k": "v"},
			UpdateInstanceMetadata: true,
			Now:                    now,
		}, func(hCtx context.Context, _ core.TransitionRecord) error {
			gotTx, ok := core.TxFromContext(hCtx)
			hookSawTx = ok && gotTx == extTx
			return nil
		})
		if err != nil {
			t.Fatalf("Transition: %v", err)
		}
		if trRes.Committed {
			t.Fatal("expected Committed=false for external transaction")
		}
		if !hookSawTx {
			t.Fatal("expected hookCtx to carry active external transaction")
		}
		if state.txCommits != 0 || state.txRollbacks != 0 {
			t.Fatalf("external tx must not be committed or rolled back by store, got commits=%d rollbacks=%d", state.txCommits, state.txRollbacks)
		}
		if !strings.HasPrefix(state.queries[0].query, "SAVEPOINT ") {
			t.Fatalf("expected SAVEPOINT first for external tx, got %s", state.queries[0].query)
		}
		if !strings.Contains(state.queries[1].query, "metadata = $3::jsonb") || !strings.Contains(state.queries[1].query, "AND current_state = $7") {
			t.Fatalf("expected metadata update and current_state check when UpdateInstanceMetadata=true, got %s", state.queries[1].query)
		}
	})
}

func TestAuditFiltersAndOrdering(t *testing.T) {
	now := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	var capturedQuery string
	var capturedArgs []driver.NamedValue

	state := &mockDBState{
		queryFn: func(query string, args []driver.NamedValue, _ bool) (driver.Rows, error) {
			capturedQuery = query
			capturedArgs = args
			return &mockRows{
				cols: []string{"id", "entity_type", "entity_id", "from_state", "event", "to_state", "version", "actor", "reason", "metadata", "created_at"},
				data: [][]driver.Value{
					{"tr-2", "order", "ord-1", "paid", "ship", "shipped", int64(3), "ops", "dispatched", []byte(`{"carrier":"ups"}`), now},
				},
			}, nil
		},
	}

	db := newMockSQLDB(t, state)
	store, err := New(db, WithSchema("orders"), WithTablePrefix("ord"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	recs, err := store.FSM().Audit(context.Background(), core.AuditQuery{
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
	if len(recs) != 1 || recs[0].ID != "tr-2" || recs[0].Metadata["carrier"] != "ups" {
		t.Fatalf("unexpected audit records: %+v", recs)
	}

	for _, want := range []string{
		`FROM "orders"."ord_fsm_transitions"`,
		"entity_type = $1",
		"entity_id = $2",
		"version > $3",
		"ORDER BY version DESC",
		"LIMIT $4 OFFSET $5",
	} {
		if !strings.Contains(capturedQuery, want) {
			t.Fatalf("expected %q in Audit query:\n%s", want, capturedQuery)
		}
	}
	if len(capturedArgs) != 5 {
		t.Fatalf("expected 5 args, got %d", len(capturedArgs))
	}

	// Verify default limit and created_at, id ascending order when EntityID is omitted.
	if _, err := store.FSM().Audit(context.Background(), core.AuditQuery{}); err != nil {
		t.Fatalf("Audit default: %v", err)
	}
	if !strings.Contains(capturedQuery, "ORDER BY created_at ASC, id ASC LIMIT $1") {
		t.Fatalf("unexpected default Audit query:\n%s", capturedQuery)
	}
	if len(capturedArgs) != 1 || capturedArgs[0].Value != int64(DefaultAuditLimit) {
		t.Fatalf("expected default limit arg %d, got %+v", DefaultAuditLimit, capturedArgs)
	}

	// Verify Limit above core.MaxAuditLimit is clamped.
	if _, err := store.FSM().Audit(context.Background(), core.AuditQuery{Limit: core.MaxAuditLimit + 500}); err != nil {
		t.Fatalf("Audit max limit: %v", err)
	}
	if len(capturedArgs) != 1 || capturedArgs[0].Value != int64(core.MaxAuditLimit) {
		t.Fatalf("expected clamped limit arg %d, got %+v", core.MaxAuditLimit, capturedArgs)
	}

	// Empty JSON object unmarshals to nil.
	if md, err := unmarshalMetadata([]byte(`{}`)); err != nil || md != nil {
		t.Fatalf("expected nil metadata for empty JSON object, got %#v err=%v", md, err)
	}
}

func TestOwnedTxPreservedWithCustomExtractorAndExternalSavepointRollback(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	created := now.Add(-time.Hour)

	t.Run("custom WithTxExtractor still sees ownedTx inside txHook", func(t *testing.T) {
		var sawLoadInTx bool
		state := &mockDBState{
			queryFn: func(query string, _ []driver.NamedValue, inTx bool) (driver.Rows, error) {
				if strings.Contains(query, "FROM \"fsm_instances\"") {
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
