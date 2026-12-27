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

	if inst.Version != 1 || inst.CurrentState != "pending" || inst.Metadata["tenant"] != "acme" {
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
	for _, valid := range []string{"", "public", "fsm_2026", "_private"} {
		if err := core.ValidateSQLIdentifier(valid); err != nil {
			t.Fatalf("expected valid identifier %q, got %v", valid, err)
		}
	}
	for _, invalid := range []string{"123abc", "bad-name", "bad;drop", "a.b"} {
		if err := core.ValidateSQLIdentifier(invalid); !errors.Is(err, core.ErrInvalidIdentifier) {
			t.Fatalf("expected ErrInvalidIdentifier for %q, got %v", invalid, err)
		}
	}

	ctx := context.Background()
	if tx, ok := core.TxFromContext(ctx); ok || tx != nil {
		t.Fatalf("expected no tx in empty context, got %v, %v", tx, ok)
	}
	var dbtx core.DBTX = (*sql.DB)(nil)
	ctxWithNil := core.WithTx(ctx, dbtx)
	if tx, ok := core.TxFromContext(ctxWithNil); !ok || tx == nil {
		t.Fatalf("expected non-nil interface value from context, got %v, %v", tx, ok)
	}
}
