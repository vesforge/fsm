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
		Initial("a&amp;b\u2028\x0b").
		Transition("a&amp;b\u2028\x0b", "go&x", "fork").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	out := m.Mermaid()
	if strings.Contains(out, "\u2028") || strings.Contains(out, "\x0b") {
		t.Fatalf("control chars leaked: %q", out)
	}
	if !strings.Contains(out, "&amp;amp&#59;b") || !strings.Contains(out, "go&amp;x") {
		t.Fatalf("ampersand not escaped: %q", out)
	}
	if strings.Contains(out, "--> fork") {
		t.Fatalf("reserved word fork must be aliased: %q", out)
	}
	if dot := m.DOT(); strings.ContainsAny(dot, "\u2028\x0b") {
		t.Fatalf("DOT leaked control chars: %q", dot)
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
		r, err := core.NewRunner(store, newHookMachine(t),
			core.WithAfterCommit[string, string, int](func(context.Context, core.TransitionRecord, int) error { return nil }),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = r.Init(ctx, "order", "z")
		if _, err := r.Fire(core.WithTx(ctx, &sql.DB{}), "order", "z", "pay", 1); !errors.Is(err, core.ErrAfterCommitInExternalTx) {
			t.Fatalf("expected ErrAfterCommitInExternalTx, got %v", err)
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
