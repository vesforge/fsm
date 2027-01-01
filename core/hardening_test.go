package core_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vesforge/fsm/core"
)

func TestHardeningNilContextAndMisc(t *testing.T) {
	//nolint:staticcheck // nil ctx is intentionally exercised.
	if ctx := core.WithTx(nil, nil); ctx == nil {
		t.Fatal("WithTx(nil) must return non-nil ctx")
	}
	//nolint:staticcheck // nil ctx is intentionally exercised.
	if ctx := core.WithScopedTx(nil, nil, nil); ctx == nil {
		t.Fatal("WithScopedTx(nil) must return non-nil ctx")
	}
	s := core.NewMemoryStore()
	//nolint:staticcheck // nil ctx is intentionally exercised.
	if _, err := s.Transition(nil, core.TransitionRequest{EntityType: "a", EntityID: "1"}, nil); err == nil {
		t.Fatal("expected not found error, not panic")
	}
	if got := (&core.ValidationError{Errors: []error{nil, nil}}).Error(); got != "fsm: invalid machine definition" {
		t.Fatalf("unexpected message %q", got)
	}
	if core.MaxAuditOffset <= 0 || core.ErrNonTransactionalDBTX == nil {
		t.Fatal("constants missing")
	}
}

func TestMermaidEscapesAmpersandAndControlChars(t *testing.T) {
	m, err := core.NewBuilder[string, string, struct{}]().
		Initial("a&amp;b\u2028\x0b\x1b[31m\x7f\u009b").
		Transition("a&amp;b\u2028\x0b\x1b[31m\x7f\u009b", "go&x\x1b[0m", "fork").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	out := m.Mermaid()
	for _, bad := range []string{"\u2028", "\x0b", "\x1b", "\x7f", "\u009b"} {
		if strings.Contains(out, bad) {
			t.Fatalf("control char %q leaked in Mermaid: %q", bad, out)
		}
	}
	if !strings.Contains(out, "&amp;amp&#59;b") || !strings.Contains(out, "go&amp;x") {
		t.Fatalf("ampersand not escaped: %q", out)
	}
	if strings.Contains(out, "--> fork") {
		t.Fatalf("reserved word fork must be aliased: %q", out)
	}
	dot := m.DOT()
	for _, bad := range []string{"\u2028", "\x0b", "\x1b", "\x7f", "\u009b"} {
		if strings.Contains(dot, bad) {
			t.Fatalf("control char %q leaked in DOT: %q", bad, dot)
		}
	}
}

func newHookMachine(t *testing.T) *core.Machine[string, string, int] {
	t.Helper()
	m, err := core.NewBuilder[string, string, int]().
		Initial("pending").
		State("paid").
		Final("shipped").
		Transition("pending", "pay", "paid").
		Transition("paid", "ship", "shipped").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestReentrantFireQueuesAfterCommitOnRoot(t *testing.T) {
	ctx := context.Background()

	t.Run("failed root discards queued nested hooks", func(t *testing.T) {
		store := core.NewMemoryStore()
		var ran []string
		var r *core.Runner[string, string, int]
		boom := errors.New("boom")
		var err error
		r, err = core.NewRunner(store, newHookMachine(t),
			core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, rec core.TransitionRecord, _ int) error {
				if rec.ToState == "paid" {
					if _, e := r.Fire(txCtx, "order", "x", "ship", 1); e != nil {
						return e
					}
					return boom
				}
				return nil
			}),
			core.WithAfterCommit[string, string, int](func(_ context.Context, rec core.TransitionRecord, _ int) error {
				ran = append(ran, rec.ToState)
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Init(ctx, "order", "x"); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Fire(ctx, "order", "x", "pay", 1); !errors.Is(err, boom) {
			t.Fatalf("expected boom, got %v", err)
		}
		if len(ran) != 0 {
			t.Fatalf("no after-commit hooks may run after rollback, got %v", ran)
		}
		if inst, _ := r.Load(ctx, "order", "x"); inst.State != "pending" || inst.Version != 1 {
			t.Fatalf("expected rollback, got %+v", inst)
		}
	})

	t.Run("failed nested fire swallowed by hook leaves no queued hooks", func(t *testing.T) {
		store := core.NewMemoryStore()
		var ran []string
		var r *core.Runner[string, string, int]
		var err error
		r, err = core.NewRunner(store, newHookMachine(t),
			core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, rec core.TransitionRecord, _ int) error {
				if rec.ToState == "paid" {
					// Invalid event: nested Fire fails; error is swallowed.
					_, _ = r.Fire(txCtx, "order", "y", "pay", 1)
				}
				return nil
			}),
			core.WithAfterCommit[string, string, int](func(_ context.Context, rec core.TransitionRecord, _ int) error {
				ran = append(ran, rec.ToState)
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = r.Init(ctx, "order", "y")
		if _, err := r.Fire(ctx, "order", "y", "pay", 1); err != nil {
			t.Fatal(err)
		}
		if len(ran) != 1 || ran[0] != "paid" {
			t.Fatalf("expected exactly the root hook, got %v", ran)
		}
	})

	t.Run("external tx without scheduler still rejected for nested hooks", func(t *testing.T) {
		store := core.NewMemoryStore()
		var nestedRan bool
		r2, err := core.NewRunner(store, newHookMachine(t),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				nestedRan = true
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		var nestedErr error
		r1, err := core.NewRunner(store, newHookMachine(t),
			core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, _ core.TransitionRecord, _ int) error {
				_, nestedErr = r2.Fire(txCtx, "order", "z2", "pay", 1)
				return nestedErr
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = r1.Init(ctx, "order", "z1")
		_, _ = r2.Init(ctx, "order", "z2")
		if _, err := r1.Fire(core.WithTx(ctx, &sql.DB{}), "order", "z1", "pay", 1); !errors.Is(err, core.ErrAfterCommitInExternalTx) {
			t.Fatalf("expected ErrAfterCommitInExternalTx, got %v (nestedErr=%v)", err, nestedErr)
		}
		if nestedRan {
			t.Fatal("nested AfterCommit must not run without scheduler in external tx")
		}
	})

	t.Run("cross-store and cleared-tx nested Fire run independently", func(t *testing.T) {
		storeA := core.NewMemoryStore()
		storeB := core.NewMemoryStore()
		var ranB []string
		rB, err := core.NewRunner(storeB, newHookMachine(t),
			core.WithAfterCommit[string, string, int](func(_ context.Context, rec core.TransitionRecord, _ int) error {
				ranB = append(ranB, rec.EntityID+":"+rec.ToState)
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		boom := errors.New("root rollback")
		var ranA []string
		var rA *core.Runner[string, string, int]
		rA, err = core.NewRunner(storeA, newHookMachine(t),
			core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, rec core.TransitionRecord, _ int) error {
				if rec.EntityID == "a1" {
					// Different store commits immediately even when root A rolls back.
					if _, e := rB.Fire(txCtx, "order", "b1", "pay", 1); e != nil {
						return e
					}
					// Cleared tx on same store sees committed state and runs independently.
					cleared := core.WithTx(txCtx, nil)
					if storeA.InExternalTx(cleared) {
						return errors.New("MemoryStore.InExternalTx must be false after WithTx(ctx, nil)")
					}
					seen, lErr := storeA.Load(cleared, "order", "a1")
					if lErr != nil || seen.CurrentState != "pending" {
						return errors.New("expected committed pending state after WithTx(ctx, nil)")
					}
					if _, e := rA.Fire(cleared, "order", "a2", "pay", 1); e != nil {
						return e
					}
					return boom
				}
				return nil
			}),
			core.WithAfterCommit[string, string, int](func(_ context.Context, rec core.TransitionRecord, _ int) error {
				ranA = append(ranA, rec.EntityID+":"+rec.ToState)
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = rA.Init(ctx, "order", "a1")
		_, _ = rA.Init(ctx, "order", "a2")
		_, _ = rB.Init(ctx, "order", "b1")

		if _, err := rA.Fire(ctx, "order", "a1", "pay", 1); !errors.Is(err, boom) {
			t.Fatalf("expected boom, got %v", err)
		}
		if len(ranB) != 1 || ranB[0] != "b1:paid" {
			t.Fatalf("expected independent store B after-commit hook to run, got %v", ranB)
		}
		if len(ranA) != 1 || ranA[0] != "a2:paid" {
			t.Fatalf("expected cleared-tx a2 after-commit hook to run and a1 discarded, got %v", ranA)
		}
	})

	t.Run("nested Fire switching to external tx does not fire prematurely on root commit", func(t *testing.T) {
		storeA := core.NewMemoryStore()
		storeB := core.NewMemoryStore()
		rB, err := core.NewRunner(storeB, newHookMachine(t),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error { return nil }),
		)
		if err != nil {
			t.Fatal(err)
		}
		var innerErr error
		rA, err := core.NewRunner(storeA, newHookMachine(t),
			core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, _ core.TransitionRecord, _ int) error {
				_, innerErr = rB.Fire(core.WithTx(txCtx, &sql.DB{}), "order", "b2", "pay", 1)
				return innerErr
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = rA.Init(ctx, "order", "a3")
		_, _ = rB.Init(ctx, "order", "b2")
		if _, err := rA.Fire(ctx, "order", "a3", "pay", 1); !errors.Is(err, core.ErrAfterCommitInExternalTx) {
			t.Fatalf("expected ErrAfterCommitInExternalTx for nested external tx without scheduler, got %v", err)
		}
	})

	t.Run("recovered panic in nested Fire discards rolled-back AfterCommit hooks", func(t *testing.T) {
		store := core.NewMemoryStore()
		var ran []string
		r2, err := core.NewRunner(store, newHookMachine(t),
			core.WithOnTransitionTx[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				panic("nested boom")
			}),
			core.WithAfterCommit[string, string, int](func(_ context.Context, rec core.TransitionRecord, _ int) error {
				ran = append(ran, "r2:"+rec.EntityID)
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		r1, err := core.NewRunner(store, newHookMachine(t),
			core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, _ core.TransitionRecord, _ int) error {
				func() {
					defer func() { _ = recover() }()
					_, _ = r2.Fire(txCtx, "order", "p2", "pay", 1)
				}()
				return nil
			}),
			core.WithAfterCommit[string, string, int](func(_ context.Context, rec core.TransitionRecord, _ int) error {
				ran = append(ran, "r1:"+rec.EntityID)
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = r1.Init(ctx, "order", "p1")
		_, _ = r2.Init(ctx, "order", "p2")
		if _, err := r1.Fire(ctx, "order", "p1", "pay", 1); err != nil {
			t.Fatalf("r1.Fire: %v", err)
		}
		if len(ran) != 1 || ran[0] != "r1:p1" {
			t.Fatalf("expected only r1:p1 after-commit hook, got %v", ran)
		}
		if st, _ := r2.Load(ctx, "order", "p2"); st.State != "pending" || st.Version != 1 {
			t.Fatalf("expected p2 rolled back, got %+v", st)
		}
	})

	t.Run("root panic closes queue so leaked ctx does not swallow future hooks", func(t *testing.T) {
		store := core.NewMemoryStore()
		var leaked context.Context
		var ran int
		r, err := core.NewRunner(store, newHookMachine(t),
			core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, rec core.TransitionRecord, _ int) error {
				if rec.EntityID == "rp1" {
					leaked = txCtx
					panic("root boom")
				}
				return nil
			}),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error {
				ran++
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = r.Init(ctx, "order", "rp1")
		_, _ = r.Init(ctx, "order", "rp2")
		func() {
			defer func() { _ = recover() }()
			_, _ = r.Fire(ctx, "order", "rp1", "pay", 1)
		}()
		if leaked == nil {
			t.Fatal("expected leaked txCtx")
		}
		if _, err := r.Fire(leaked, "order", "rp2", "pay", 1); err != nil {
			t.Fatalf("Fire with leaked ctx: %v", err)
		}
		if ran != 1 {
			t.Fatalf("expected follow-up AfterCommit hook to run once, got %d", ran)
		}
	})

	t.Run("nested Fire runs root validator preflight and post-transition scheduler preserves FireResult", func(t *testing.T) {
		store := core.NewMemoryStore()
		validatorCalled := false
		r2, err := core.NewRunner(store, newHookMachine(t),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error { return nil }),
		)
		if err != nil {
			t.Fatal(err)
		}
		r1, err := core.NewRunner(store, newHookMachine(t),
			core.WithAfterCommitScheduler[string, string, int](func(context.Context, func(context.Context) error) error {
				return core.ErrAfterCommitInExternalTx
			}),
			core.WithAfterCommitValidator[string, string, int](func(context.Context) error {
				validatorCalled = true
				return core.ErrAfterCommitInExternalTx
			}),
			core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, _ core.TransitionRecord, _ int) error {
				_, e := r2.Fire(txCtx, "order", "v2", "pay", 1)
				return e
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = r1.Init(ctx, "order", "v1")
		_, _ = r2.Init(ctx, "order", "v2")
		if _, err := r1.Fire(core.WithTx(ctx, &sql.DB{}), "order", "v1", "pay", 1); !errors.Is(err, core.ErrAfterCommitInExternalTx) {
			t.Fatalf("expected ErrAfterCommitInExternalTx, got %v", err)
		}
		if !validatorCalled {
			t.Fatal("expected root validator invoked for nested Fire relying on root scheduler")
		}

		// Without validator, post-transition ErrAfterCommitInExternalTx still returns applied FireResult.
		r3, err := core.NewRunner(store, newHookMachine(t),
			core.WithAfterCommitScheduler[string, string, int](func(context.Context, func(context.Context) error) error {
				return core.ErrAfterCommitInExternalTx
			}),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error { return nil }),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = r3.Init(ctx, "order", "v3")
		res, err := r3.Fire(core.WithTx(ctx, &sql.DB{}), "order", "v3", "pay", 1)
		if !errors.Is(err, core.ErrAfterCommitInExternalTx) {
			t.Fatalf("expected ErrAfterCommitInExternalTx, got %v", err)
		}
		if res.Instance.Version != 2 || res.Instance.State != "paid" {
			t.Fatalf("expected applied FireResult preserved on post-transition scheduler failure, got %+v", res)
		}
	})
}

func TestMemoryStoreCancelAndLeakedOverlay(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryStore()
	m := newHookMachine(t)

	var leaked context.Context
	entered := make(chan struct{})
	release := make(chan struct{})
	r, err := core.NewRunner(store, m,
		core.WithOnTransitionTx[string, string, int](func(txCtx context.Context, _ core.TransitionRecord, _ int) error {
			leaked = txCtx
			close(entered)
			<-release
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = r.Init(ctx, "order", "c1")

	done := make(chan error, 1)
	go func() {
		_, e := r.Fire(ctx, "order", "c1", "pay", 1)
		done <- e
	}()
	<-entered

	// A competing transition on the locked entity must give up when its ctx is cancelled.
	cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = store.Transition(cctx, core.TransitionRequest{
		TransitionID: "t2", EntityType: "order", EntityID: "c1",
		FromState: "pending", Event: "pay", ToState: "paid", ExpectedVersion: 1, Now: time.Now(),
	}, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded while waiting for entity lock, got %v", err)
	}

	close(release)
	if e := <-done; e != nil {
		t.Fatalf("Fire: %v", e)
	}

	// After commit the overlay is closed: a leaked ctx must not double-count committed audit rows.
	recs, err := store.Audit(leaked, core.AuditQuery{EntityType: "order", EntityID: "c1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("expected exactly 1 audit record, got %d", len(recs))
	}

	// Leaked closed overlay must also fall back cleanly on Transition without panicking.
	_, err = store.Transition(leaked, core.TransitionRequest{
		TransitionID: "t3", EntityType: "order", EntityID: "c1",
		FromState: "paid", Event: "ship", ToState: "shipped", ExpectedVersion: 2, Now: time.Now(),
	}, nil)
	if err != nil {
		t.Fatalf("Transition with closed leaked overlay failed: %v", err)
	}

	// Audit Offset above MaxAuditOffset must be clamped safely.
	clamped, err := store.Audit(ctx, core.AuditQuery{Offset: core.MaxAuditOffset + 500})
	if err != nil || len(clamped) != 0 {
		t.Fatalf("expected empty result for large offset, got %d err=%v", len(clamped), err)
	}
}

func TestWithTxNilClearsScopedTx(t *testing.T) {
	ctx := core.WithScopedTx(context.Background(), &sql.DB{}, "owner")
	cleared := core.WithTx(ctx, nil)
	if !core.IsTxCleared(cleared) || core.IsTxCleared(ctx) {
		t.Fatal("IsTxCleared must reflect the latest binding")
	}
	if _, ok := core.TxFromContextForOwner(cleared, "owner"); ok {
		t.Fatal("cleared ctx must not expose scoped tx")
	}
}
