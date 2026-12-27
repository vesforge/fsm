package core_test

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vesforge/fsm/core"
)

type fixedClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.now
	c.now = c.now.Add(time.Second)
	return t
}

func newOrderMachine(t *testing.T, hookErr error) *core.Machine[string, string, int] {
	t.Helper()
	b := core.NewBuilder[string, string, int]().
		Initial("pending").
		Final("shipped").
		Transition("pending", "pay", "paid",
			core.WithGuard("positive", func(_ context.Context, tc core.TransitionContext[string, string, int]) (bool, error) {
				return tc.Data > 0, nil
			}),
			core.WithAction("effect", func(_ context.Context, _ core.TransitionContext[string, string, int]) error {
				return hookErr
			}),
		).
		Transition("paid", "retry", "paid").
		Transition("paid", "ship", "shipped")

	m, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	return m
}

func TestRunnerLifecycleAndOptimisticLocking(t *testing.T) {
	store := core.NewMemoryStore()
	m := newOrderMachine(t, nil)
	clk := &fixedClock{now: time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)}

	var txHookCalls int
	var afterCommitCalls int

	if _, err := core.NewRunner[string, string, int](nil, m); !errors.Is(err, core.ErrNilStore) {
		t.Fatalf("expected ErrNilStore, got %v", err)
	}
	if _, err := core.NewRunner[string, string, int](store, nil); !errors.Is(err, core.ErrNilMachine) {
		t.Fatalf("expected ErrNilMachine, got %v", err)
	}

	r, err := core.NewRunner(store, m,
		core.WithRunnerClock[string, string, int](clk),
		core.WithOnTransitionTx[string, string, int](func(ctx context.Context, rec core.TransitionRecord, _ int) error {
			txHookCalls++
			// Verify calling Load/Audit on MemoryStore inside txHook does not deadlock.
			if _, loadErr := store.Load(ctx, rec.EntityType, rec.EntityID); loadErr != nil {
				return loadErr
			}
			return nil
		}),
		core.WithAfterCommit[string, string, int](func(_ context.Context, _ core.TransitionRecord, _ int) error {
			afterCommitCalls++
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	ctx := context.Background()

	if _, err := r.Init(ctx, "", "1"); !errors.Is(err, core.ErrEmptyEntityType) {
		t.Fatalf("expected ErrEmptyEntityType, got %v", err)
	}
	if _, err := r.Init(ctx, "order", ""); !errors.Is(err, core.ErrEmptyEntityID) {
		t.Fatalf("expected ErrEmptyEntityID, got %v", err)
	}

	initMeta := map[string]string{"tenant": "acme"}
	inst, err := r.Init(ctx, "order", "ord-1", core.WithInitialMetadata(initMeta))
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	initMeta["tenant"] = "mutated"

	if inst.Version != 1 || inst.State != "pending" || inst.Metadata["tenant"] != "acme" {
		t.Fatalf("unexpected initial instance: %+v", inst)
	}

	if _, err := r.Init(ctx, "order", "ord-1"); !errors.Is(err, core.ErrEntityAlreadyExists) {
		t.Fatalf("expected ErrEntityAlreadyExists, got %v", err)
	}

	if _, err := r.Load(ctx, "order", "missing"); !errors.Is(err, core.ErrEntityNotFound) {
		t.Fatalf("expected ErrEntityNotFound, got %v", err)
	}

	loaded, err := r.Load(ctx, "order", "ord-1")
	if err != nil || loaded.State != "pending" || loaded.Version != 1 {
		t.Fatalf("unexpected Load result: %+v, err=%v", loaded, err)
	}

	// Explicit WithExpectedVersion(0) must be enforced and fail with ErrVersionConflict.
	if _, err := r.Fire(ctx, "order", "ord-1", "pay", 100, core.WithExpectedVersion(0)); !errors.Is(err, core.ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict for expected version 0, got %v", err)
	}

	// Guard rejection leaves version=1 and writes no audit records.
	if _, err := r.Fire(ctx, "order", "ord-1", "pay", 0, core.WithExpectedVersion(1)); !errors.Is(err, core.ErrGuardRejected) {
		t.Fatalf("expected ErrGuardRejected, got %v", err)
	}

	// Successful transition preserving instance metadata.
	res1, err := r.Fire(ctx, "order", "ord-1", "pay", 250,
		core.WithExpectedVersion(1),
		core.WithActor("user-42"),
		core.WithReason("checkout"),
		core.WithTransitionMetadata(map[string]string{"gateway": "stripe"}),
	)
	if err != nil {
		t.Fatalf("Fire pay failed: %v", err)
	}
	if res1.Instance.Version != 2 || res1.Instance.State != "paid" || !res1.Changed {
		t.Fatalf("unexpected Fire result: %+v", res1)
	}
	if res1.Instance.Metadata["tenant"] != "acme" {
		t.Fatalf("expected instance metadata preserved, got %v", res1.Instance.Metadata)
	}
	if res1.Transition.Version != 2 || res1.Transition.Actor != "user-42" || res1.Transition.Metadata["gateway"] != "stripe" {
		t.Fatalf("unexpected TransitionRecord: %+v", res1.Transition)
	}

	// Self-transition sets Changed=false, bumps version, and replaces instance metadata when requested.
	res2, err := r.Fire(ctx, "order", "ord-1", "retry", 1,
		core.WithExpectedVersion(2),
		core.WithInstanceMetadata(map[string]string{"attempt": "2"}),
	)
	if err != nil {
		t.Fatalf("Fire retry failed: %v", err)
	}
	if res2.Changed || res2.Instance.Version != 3 || res2.Instance.Metadata["attempt"] != "2" {
		t.Fatalf("unexpected self-transition result: %+v", res2)
	}
	if _, exists := res2.Instance.Metadata["tenant"]; exists {
		t.Fatalf("expected WithInstanceMetadata to replace existing metadata, got %v", res2.Instance.Metadata)
	}

	// Clearing instance metadata via WithInstanceMetadata(nil).
	res3, err := r.Fire(ctx, "order", "ord-1", "ship", 1,
		core.WithExpectedVersion(3),
		core.WithInstanceMetadata(nil),
	)
	if err != nil {
		t.Fatalf("Fire ship failed: %v", err)
	}
	if res3.Instance.Version != 4 || res3.Instance.State != "shipped" || len(res3.Instance.Metadata) != 0 {
		t.Fatalf("unexpected final transition result: %+v", res3)
	}

	if txHookCalls != 3 || afterCommitCalls != 3 {
		t.Fatalf("expected 3 txHook and 3 afterCommit calls, got %d and %d", txHookCalls, afterCommitCalls)
	}

	// Audit queries: ascending, descending, AfterVersion, Limit, Offset.
	asc, err := r.Audit(ctx, "order", "ord-1")
	if err != nil || len(asc) != 3 {
		t.Fatalf("expected 3 audit records, got %d, err=%v", len(asc), err)
	}
	if asc[0].Version != 2 || asc[1].Version != 3 || asc[2].Version != 4 {
		t.Fatalf("unexpected ascending audit order: %+v", asc)
	}

	desc, err := r.Audit(ctx, "order", "ord-1",
		core.WithAuditDescending(true),
		core.WithAfterVersion(2),
		core.WithAuditLimit(1),
		core.WithAuditOffset(1),
	)
	if err != nil || len(desc) != 1 || desc[0].Version != 3 {
		t.Fatalf("unexpected filtered descending audit: %+v, err=%v", desc, err)
	}
}

func TestRunnerRollbackOnTxHookOrEffectError(t *testing.T) {
	ctx := context.Background()

	t.Run("txHook error rolls back", func(t *testing.T) {
		store := core.NewMemoryStore()
		m := newOrderMachine(t, nil)
		txErr := errors.New("outbox insert failed")
		afterCalled := false

		r, err := core.NewRunner(store, m,
			core.WithOnTransitionTx[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				return txErr
			}),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				afterCalled = true
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner failed: %v", err)
		}
		if _, err := r.Init(ctx, "order", "ord-1"); err != nil {
			t.Fatalf("Init failed: %v", err)
		}
		if _, err := r.Fire(ctx, "order", "ord-1", "pay", 10); !errors.Is(err, txErr) {
			t.Fatalf("expected txErr, got %v", err)
		}
		if afterCalled {
			t.Fatal("AfterCommit must not run on rollback")
		}
		inst, err := r.Load(ctx, "order", "ord-1")
		if err != nil || inst.State != "pending" || inst.Version != 1 {
			t.Fatalf("expected state pending version 1 after rollback, got %+v, err=%v", inst, err)
		}
		recs, err := r.Audit(ctx, "order", "ord-1")
		if err != nil || len(recs) != 0 {
			t.Fatalf("expected 0 audit rows after rollback, got %d, err=%v", len(recs), err)
		}
	})

	t.Run("machine action error rolls back", func(t *testing.T) {
		store := core.NewMemoryStore()
		actErr := errors.New("action failed")
		m := newOrderMachine(t, actErr)

		r, err := core.NewRunner(store, m)
		if err != nil {
			t.Fatalf("NewRunner failed: %v", err)
		}
		if _, err := r.Init(ctx, "order", "ord-2"); err != nil {
			t.Fatalf("Init failed: %v", err)
		}
		if _, err := r.Fire(ctx, "order", "ord-2", "pay", 10); !errors.Is(err, actErr) {
			t.Fatalf("expected actErr, got %v", err)
		}
		inst, err := r.Load(ctx, "order", "ord-2")
		if err != nil || inst.State != "pending" || inst.Version != 1 {
			t.Fatalf("expected state pending version 1 after rollback, got %+v, err=%v", inst, err)
		}
	})
}

func TestMemoryStoreConcurrentOptimisticLocking(t *testing.T) {
	store := core.NewMemoryStore()
	m := newOrderMachine(t, nil)
	r, err := core.NewRunner(store, m)
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	ctx := context.Background()
	if _, err := r.Init(ctx, "order", "race-1"); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	const workers = 10
	var successes atomic.Int32
	var conflicts atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, fireErr := r.Fire(ctx, "order", "race-1", "pay", 100, core.WithExpectedVersion(1))
			if fireErr == nil {
				successes.Add(1)
				return
			}
			if errors.Is(fireErr, core.ErrVersionConflict) {
				conflicts.Add(1)
				return
			}
			t.Errorf("unexpected error: %v", fireErr)
		}()
	}

	close(start)
	wg.Wait()

	if successes.Load() != 1 || conflicts.Load() != workers-1 {
		t.Fatalf("expected 1 success and %d conflicts, got %d and %d", workers-1, successes.Load(), conflicts.Load())
	}

	recs, err := r.Audit(ctx, "order", "race-1")
	if err != nil || len(recs) != 1 {
		t.Fatalf("expected 1 audit record, got %d, err=%v", len(recs), err)
	}
}

func TestDBHelpers(t *testing.T) {
	for _, valid := range []string{"", "public", "fsm_2026", "_private", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"} {
		if err := core.ValidateSQLIdentifier(valid); err != nil {
			t.Fatalf("expected valid identifier %q (len=%d), got %v", valid, len(valid), err)
		}
	}
	for _, invalid := range []string{"123abc", "bad-name", "bad;drop", "a.b", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"} {
		if err := core.ValidateSQLIdentifier(invalid); !errors.Is(err, core.ErrInvalidIdentifier) {
			t.Fatalf("expected ErrInvalidIdentifier for %q (len=%d), got %v", invalid, len(invalid), err)
		}
	}
	if err := core.ValidateTablePrefix("12345678901234567890"); err == nil {
		// Starts with digit, check letter-prefixed 20-byte prefix below.
		t.Fatal("expected digit-leading prefix to fail")
	}
	if err := core.ValidateTablePrefix("a2345678901234567890"); err != nil {
		t.Fatalf("expected 20-byte prefix to succeed, got %v", err)
	}
	if err := core.ValidateTablePrefix("a23456789012345678901"); !errors.Is(err, core.ErrInvalidIdentifier) {
		t.Fatalf("expected 21-byte prefix to fail, got %v", err)
	}

	ctx := context.Background()
	if tx, ok := core.TxFromContext(ctx); ok || tx != nil {
		t.Fatalf("expected no tx in empty context, got %v, %v", tx, ok)
	}
	if tx, ok := core.TxFromContext(context.TODO()); ok || tx != nil {
		t.Fatalf("expected no tx in todo context, got %v, %v", tx, ok)
	}

	// Typed-nil DBTX must be rejected by both WithTx and TxFromContext.
	var typedNil *sql.DB
	ctxWithTypedNil := core.WithTx(ctx, typedNil)
	if tx, ok := core.TxFromContext(ctxWithTypedNil); ok || tx != nil {
		t.Fatalf("expected typed-nil DBTX rejected, got %v, %v", tx, ok)
	}

	// Valid non-nil DBTX is retained, and attaching typed-nil clears it.
	validDB := &sql.DB{}
	ctxWithValid := core.WithTx(ctx, validDB)
	if tx, ok := core.TxFromContext(ctxWithValid); !ok || tx != validDB {
		t.Fatalf("expected non-nil DBTX, got %v, %v", tx, ok)
	}
	clearedCtx := core.WithTx(ctxWithValid, typedNil)
	if tx, ok := core.TxFromContext(clearedCtx); ok || tx != nil {
		t.Fatalf("expected typed-nil WithTx to clear outer tx, got %v, %v", tx, ok)
	}
}

func TestAfterCommitSemantics(t *testing.T) {
	ctx := context.Background()
	m := newOrderMachine(t, nil)

	t.Run("error joins hooks and preserves committed FireResult", func(t *testing.T) {
		store := core.NewMemoryStore()
		err1 := errors.New("webhook failed")
		err2 := errors.New("metrics failed")

		r, err := core.NewRunner(store, m,
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error { return err1 }),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error { return err2 }),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := r.Init(ctx, "order", "ord-ac-1"); err != nil {
			t.Fatalf("Init: %v", err)
		}

		res, err := r.Fire(ctx, "order", "ord-ac-1", "pay", 10)
		if !errors.Is(err, core.ErrAfterCommit) || !errors.Is(err, err1) || !errors.Is(err, err2) {
			t.Fatalf("expected ErrAfterCommit joining err1 and err2, got %v", err)
		}
		if res.Instance.State != "paid" || res.Instance.Version != 2 || res.Transition.Version != 2 {
			t.Fatalf("expected committed FireResult preserved, got %+v", res)
		}
	})

	t.Run("external tx without scheduler returns ErrAfterCommitInExternalTx", func(t *testing.T) {
		store := core.NewMemoryStore()
		called := false
		r, err := core.NewRunner(store, m,
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				called = true
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := r.Init(ctx, "order", "ord-ac-2"); err != nil {
			t.Fatalf("Init: %v", err)
		}

		extCtx := core.WithTx(ctx, &sql.DB{})
		res, err := r.Fire(extCtx, "order", "ord-ac-2", "pay", 10)
		if !errors.Is(err, core.ErrAfterCommitInExternalTx) {
			t.Fatalf("expected ErrAfterCommitInExternalTx, got %v", err)
		}
		if called {
			t.Fatal("AfterCommit must not fire prematurely in external tx")
		}
		if res.Instance.Version != 0 {
			t.Fatalf("expected zero FireResult on ErrAfterCommitInExternalTx, got %+v", res)
		}
		loaded, loadErr := r.Load(ctx, "order", "ord-ac-2")
		if loadErr != nil || loaded.State != "pending" || loaded.Version != 1 {
			t.Fatalf("expected pre-transition state pending@v1 after fail-fast ErrAfterCommitInExternalTx, got %+v, err=%v", loaded, loadErr)
		}
	})

	t.Run("external tx scheduler error returns zero FireResult wrapped with ErrAfterCommit", func(t *testing.T) {
		store := core.NewMemoryStore()
		schedErr := errors.New("scheduler unavailable")
		r, err := core.NewRunner(store, m,
			core.WithAfterCommitScheduler[string, string, int](func(context.Context, func(context.Context) error) error {
				return schedErr
			}),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := r.Init(ctx, "order", "ord-ac-sched-err"); err != nil {
			t.Fatalf("Init: %v", err)
		}

		extCtx := core.WithTx(ctx, &sql.DB{})
		res, err := r.Fire(extCtx, "order", "ord-ac-sched-err", "pay", 10)
		if !errors.Is(err, core.ErrAfterCommit) || !errors.Is(err, schedErr) {
			t.Fatalf("expected ErrAfterCommit wrapping schedErr, got %v", err)
		}
		if res.Instance.Version != 0 {
			t.Fatalf("expected zero FireResult when scheduler fails in external tx, got %+v", res)
		}
	})

	t.Run("external tx with scheduler defers hooks until commit", func(t *testing.T) {
		store := core.NewMemoryStore()
		var deferred []func(context.Context) error
		called := false

		r, err := core.NewRunner(store, m,
			core.WithAfterCommitScheduler[string, string, int](func(_ context.Context, run func(context.Context) error) error {
				deferred = append(deferred, run)
				return nil
			}),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				called = true
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := r.Init(ctx, "order", "ord-ac-3"); err != nil {
			t.Fatalf("Init: %v", err)
		}

		extCtx := core.WithTx(ctx, &sql.DB{})
		res, err := r.Fire(extCtx, "order", "ord-ac-3", "pay", 10)
		if err != nil {
			t.Fatalf("Fire: %v", err)
		}
		if res.Instance.State != "paid" || res.Instance.Version != 2 {
			t.Fatalf("unexpected FireResult: %+v", res)
		}
		if called || len(deferred) != 1 {
			t.Fatalf("expected 1 deferred callback and 0 immediate calls, got called=%v deferred=%d", called, len(deferred))
		}
		if err := deferred[0](ctx); err != nil {
			t.Fatalf("deferred run failed: %v", err)
		}
		if !called {
			t.Fatal("expected deferred callback to execute AfterCommit hook")
		}
	})
}

func TestMemoryStoreConcurrentHooksAndReadYourOwnWrites(t *testing.T) {
	store := core.NewMemoryStore()
	var actionCalls atomic.Int32
	var txHookCalls atomic.Int32

	m, err := core.NewBuilder[string, string, int]().
		Initial("pending").
		Final("paid").
		Transition("pending", "pay", "paid", core.WithAction("act", func(context.Context, core.TransitionContext[string, string, int]) error {
			actionCalls.Add(1)
			time.Sleep(10 * time.Millisecond)
			return nil
		})).
		Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	r, err := core.NewRunner(store, m,
		core.WithOnTransitionTx[string, string, int](func(ctx context.Context, rec core.TransitionRecord, _ int) error {
			txHookCalls.Add(1)
			loaded, loadErr := store.Load(ctx, rec.EntityType, rec.EntityID)
			if loadErr != nil {
				return loadErr
			}
			if loaded.CurrentState != "paid" || loaded.Version != 2 {
				t.Errorf("expected read-your-own-writes paid@v2 inside txHook, got %+v", loaded)
			}
			recs, auditErr := store.Audit(ctx, core.AuditQuery{EntityType: rec.EntityType, EntityID: rec.EntityID})
			if auditErr != nil {
				return auditErr
			}
			if len(recs) != 1 || recs[0].ID != rec.ID {
				t.Errorf("expected appended audit record visible inside txHook, got %+v", recs)
			}
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	ctx := context.Background()
	if _, err := r.Init(ctx, "order", "ryow-1"); err != nil {
		t.Fatalf("Init: %v", err)
	}

	const workers = 8
	var wg sync.WaitGroup
	var wins, conflicts atomic.Int32
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, fireErr := r.Fire(ctx, "order", "ryow-1", "pay", 1, core.WithExpectedVersion(1))
			if fireErr == nil {
				wins.Add(1)
			} else if errors.Is(fireErr, core.ErrVersionConflict) {
				conflicts.Add(1)
			} else {
				t.Errorf("unexpected error: %v", fireErr)
			}
		}()
	}
	close(start)
	wg.Wait()

	if wins.Load() != 1 || conflicts.Load() != workers-1 {
		t.Fatalf("expected 1 win and %d conflicts, got %d and %d", workers-1, wins.Load(), conflicts.Load())
	}
	if actionCalls.Load() != 1 || txHookCalls.Load() != 1 {
		t.Fatalf("expected Action and OnTransitionTx called exactly once, got action=%d txHook=%d", actionCalls.Load(), txHookCalls.Load())
	}
}

func TestMemoryStoreAuditLimitAndMultiEntityOrdering(t *testing.T) {
	store := core.NewMemoryStore()
	m := newOrderMachine(t, nil)
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	clk := &fixedClock{now: base}

	r, err := core.NewRunner(store, m, core.WithRunnerClock[string, string, int](clk))
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	ctx := context.Background()

	// Create 120 transitions across two entities to verify DefaultAuditLimit=100 and created_at ordering.
	for i := 0; i < 60; i++ {
		id := "e1-" + string(rune('a'+(i%26))) + "-" + time.Duration(i).String()
		if _, err := r.Init(ctx, "order", id); err != nil {
			t.Fatalf("Init %s: %v", id, err)
		}
		if _, err := r.Fire(ctx, "order", id, "pay", 1); err != nil {
			t.Fatalf("Fire pay %s: %v", id, err)
		}
		if _, err := r.Fire(ctx, "order", id, "ship", 1); err != nil {
			t.Fatalf("Fire ship %s: %v", id, err)
		}
	}

	allDefault, err := r.Audit(ctx, "order", "")
	if err != nil {
		t.Fatalf("Audit default: %v", err)
	}
	if len(allDefault) != core.DefaultAuditLimit {
		t.Fatalf("expected DefaultAuditLimit=%d records, got %d", core.DefaultAuditLimit, len(allDefault))
	}
	for i := 1; i < len(allDefault); i++ {
		prev, cur := allDefault[i-1], allDefault[i]
		if cur.CreatedAt.Before(prev.CreatedAt) || (cur.CreatedAt.Equal(prev.CreatedAt) && cur.ID < prev.ID) {
			t.Fatalf("multi-entity audit not ordered by (created_at, id) ASC at %d: %+v vs %+v", i, prev, cur)
		}
	}

	descDefault, err := r.Audit(ctx, "", "", core.WithAuditDescending(true))
	if err != nil {
		t.Fatalf("Audit desc: %v", err)
	}
	if len(descDefault) != core.DefaultAuditLimit {
		t.Fatalf("expected DefaultAuditLimit=%d desc records, got %d", core.DefaultAuditLimit, len(descDefault))
	}
	for i := 1; i < len(descDefault); i++ {
		prev, cur := descDefault[i-1], descDefault[i]
		if cur.CreatedAt.After(prev.CreatedAt) || (cur.CreatedAt.Equal(prev.CreatedAt) && cur.ID > prev.ID) {
			t.Fatalf("multi-entity audit not ordered by (created_at, id) DESC at %d: %+v vs %+v", i, prev, cur)
		}
	}
}

func TestMemoryStorePanicRollbackFromStateAndZeroValue(t *testing.T) {
	ctx := context.Background()

	t.Run("zero-value MemoryStore works without panic", func(t *testing.T) {
		var store core.MemoryStore
		now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
		if err := store.Create(ctx, core.Instance{
			EntityType:   "order",
			EntityID:     "zero-1",
			CurrentState: "pending",
			Version:      1,
			CreatedAt:    now,
			UpdatedAt:    now,
		}); err != nil {
			t.Fatalf("Create on zero-value MemoryStore: %v", err)
		}
		inst, err := store.Load(ctx, "order", "zero-1")
		if err != nil || inst.CurrentState != "pending" || inst.Version != 1 {
			t.Fatalf("Load on zero-value MemoryStore: %+v, err=%v", inst, err)
		}
	})

	t.Run("FromState mismatch returns ErrVersionConflict", func(t *testing.T) {
		store := core.NewMemoryStore()
		now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
		if err := store.Create(ctx, core.Instance{
			EntityType:   "order",
			EntityID:     "fs-1",
			CurrentState: "pending",
			Version:      1,
			CreatedAt:    now,
			UpdatedAt:    now,
		}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		_, err := store.Transition(ctx, core.TransitionRequest{
			TransitionID:    "tr-mismatch",
			EntityType:      "order",
			EntityID:        "fs-1",
			FromState:       "paid",
			Event:           "ship",
			ToState:         "shipped",
			ExpectedVersion: 1,
			Now:             now,
		}, nil)
		if !errors.Is(err, core.ErrVersionConflict) {
			t.Fatalf("expected ErrVersionConflict on FromState mismatch, got %v", err)
		}
		inst, loadErr := store.Load(ctx, "order", "fs-1")
		if loadErr != nil || inst.CurrentState != "pending" || inst.Version != 1 {
			t.Fatalf("expected instance unchanged after FromState mismatch, got %+v, err=%v", inst, loadErr)
		}
		recs, auditErr := store.Audit(ctx, core.AuditQuery{EntityType: "order", EntityID: "fs-1"})
		if auditErr != nil || len(recs) != 0 {
			t.Fatalf("expected 0 audit records after FromState mismatch, got %d, err=%v", len(recs), auditErr)
		}
	})

	t.Run("panicking txHook rolls back instance and audit record before re-panicking", func(t *testing.T) {
		store := core.NewMemoryStore()
		m := newOrderMachine(t, nil)
		r, err := core.NewRunner(store, m,
			core.WithOnTransitionTx[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				panic("boom inside txHook")
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := r.Init(ctx, "order", "panic-1"); err != nil {
			t.Fatalf("Init: %v", err)
		}

		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_, _ = r.Fire(ctx, "order", "panic-1", "pay", 10)
		}()
		if recovered != "boom inside txHook" {
			t.Fatalf("expected panic re-raised, got %v", recovered)
		}

		inst, loadErr := r.Load(ctx, "order", "panic-1")
		if loadErr != nil || inst.State != "pending" || inst.Version != 1 {
			t.Fatalf("expected rollback to pending@v1 after txHook panic, got %+v, err=%v", inst, loadErr)
		}
		recs, auditErr := r.Audit(ctx, "order", "panic-1")
		if auditErr != nil || len(recs) != 0 {
			t.Fatalf("expected 0 audit records after txHook panic, got %d, err=%v", len(recs), auditErr)
		}
	})
}
