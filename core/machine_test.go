package core_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/vesforge/fsm/core"
)

type orderState string

const (
	statePending   orderState = "pending"
	statePaid      orderState = "paid"
	stateShipped   orderState = "shipped"
	stateCancelled orderState = "cancelled"
)

type orderEvent string

const (
	eventPay    orderEvent = "pay"
	eventShip   orderEvent = "ship"
	eventCancel orderEvent = "cancel"
	eventRetry  orderEvent = "retry"
)

type orderData struct {
	Amount int
	VIP    bool
}

type collidingSymbol struct {
	id   int
	name string
}

func (s collidingSymbol) String() string {
	return s.name
}

func TestBuilderValidationErrors(t *testing.T) {
	t.Run("empty builder", func(t *testing.T) {
		_, err := core.NewBuilder[string, string, struct{}]().Build()
		if !errors.Is(err, core.ErrNoStates) {
			t.Fatalf("expected ErrNoStates, got %v", err)
		}
		if !errors.Is(err, core.ErrMissingInitialState) {
			t.Fatalf("expected ErrMissingInitialState, got %v", err)
		}
	})

	t.Run("multiple initial states including A-B-A oscillation", func(t *testing.T) {
		_, err := core.NewBuilder[string, string, struct{}]().
			Initial("a").
			Initial("b").
			Initial("a").
			Transition("a", "go", "b").
			Build()
		if !errors.Is(err, core.ErrMultipleInitialStates) {
			t.Fatalf("expected ErrMultipleInitialStates, got %v", err)
		}
	})

	t.Run("idempotent initial state", func(t *testing.T) {
		m, err := core.NewBuilder[string, string, struct{}]().
			Initial("a").
			Initial("a").
			Build()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if m.InitialState() != "a" {
			t.Fatalf("expected initial state a, got %q", m.InitialState())
		}
	})

	t.Run("empty and duplicate formatted names", func(t *testing.T) {
		_, err := core.NewBuilder[collidingSymbol, collidingSymbol, struct{}]().
			Initial(collidingSymbol{id: 1, name: ""}).
			Transition(
				collidingSymbol{id: 1, name: ""},
				collidingSymbol{id: 10, name: ""},
				collidingSymbol{id: 2, name: "dup"},
			).
			Transition(
				collidingSymbol{id: 2, name: "dup"},
				collidingSymbol{id: 11, name: "ev"},
				collidingSymbol{id: 3, name: "dup"},
			).
			Transition(
				collidingSymbol{id: 3, name: "dup"},
				collidingSymbol{id: 12, name: "ev"},
				collidingSymbol{id: 1, name: ""},
			).
			Build()

		for _, target := range []error{
			core.ErrEmptyStateName,
			core.ErrEmptyEventName,
			core.ErrDuplicateStateName,
			core.ErrDuplicateEventName,
		} {
			if !errors.Is(err, target) {
				t.Fatalf("expected %v in %v", target, err)
			}
		}
	})

	t.Run("nil callbacks", func(t *testing.T) {
		_, err := core.NewBuilder[string, string, struct{}]().
			Initial("a").
			State("a", core.WithOnEnter[string, struct{}](nil)).
			OnExit("a", nil).
			Transition("a", "go", "b", core.WithGuard[string, string, struct{}]("g", nil), core.WithAction[string, string, struct{}]("act", nil)).
			Transition("a", "go", "c", core.WithGuard[string, string, struct{}]("g2", func(context.Context, core.TransitionContext[string, string, struct{}]) (bool, error) {
				return true, nil
			})).
			Build()
		if !errors.Is(err, core.ErrNilCallback) {
			t.Fatalf("expected ErrNilCallback, got %v", err)
		}
		if errors.Is(err, core.ErrDuplicateTransition) {
			t.Fatalf("nil guard must not trigger spurious ErrDuplicateTransition, got %v", err)
		}
	})

	t.Run("transition from final state", func(t *testing.T) {
		_, err := core.NewBuilder[string, string, struct{}]().
			Initial("a").
			Final("done").
			Transition("a", "finish", "done").
			Transition("done", "reopen", "a").
			Build()
		if !errors.Is(err, core.ErrTransitionFromFinalState) {
			t.Fatalf("expected ErrTransitionFromFinalState, got %v", err)
		}
	})

	t.Run("ambiguous duplicate transitions without all guarded", func(t *testing.T) {
		_, err := core.NewBuilder[string, string, struct{}]().
			Initial("a").
			Transition("a", "go", "b", core.WithGuard[string, string, struct{}]("g1", func(context.Context, core.TransitionContext[string, string, struct{}]) (bool, error) {
				return true, nil
			})).
			Transition("a", "go", "c").
			Build()
		if !errors.Is(err, core.ErrDuplicateTransition) {
			t.Fatalf("expected ErrDuplicateTransition, got %v", err)
		}
	})

	t.Run("unreachable state", func(t *testing.T) {
		_, err := core.NewBuilder[string, string, struct{}]().
			Initial("a").
			State("orphan").
			Build()
		if !errors.Is(err, core.ErrUnreachableState) {
			t.Fatalf("expected ErrUnreachableState, got %v", err)
		}
	})

	t.Run("without reachability check allows orphan state", func(t *testing.T) {
		m, err := core.NewBuilder[string, string, struct{}]().
			Initial("a").
			State("orphan").
			WithoutReachabilityCheck().
			Build()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !m.HasState("orphan") {
			t.Fatal("expected orphan state to exist")
		}
	})

	t.Run("cyclic graph without final states is valid", func(t *testing.T) {
		m, err := core.NewBuilder[string, string, struct{}]().
			Initial("idle").
			Transition("idle", "start", "running").
			Transition("running", "pause", "idle").
			Build()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if m.IsFinal("idle") || m.IsFinal("running") {
			t.Fatal("expected no final states")
		}
	})
}

func TestMachineExecutionAndGuards(t *testing.T) {
	var trace []string

	m, err := core.NewBuilder[orderState, orderEvent, orderData]().
		Initial(statePending).
		State(statePending,
			core.WithOnExit(func(_ context.Context, st orderState, _ orderData) error {
				trace = append(trace, "exit:"+string(st))
				return nil
			}),
		).
		OnEnter(statePaid, func(_ context.Context, st orderState, _ orderData) error {
			trace = append(trace, "enter:"+string(st))
			return nil
		}).
		Final(stateShipped).
		Final(stateCancelled, core.WithOnEnter(func(_ context.Context, st orderState, _ orderData) error {
			trace = append(trace, "enter:"+string(st))
			return nil
		})).
		Transition(statePending, eventPay, statePaid,
			core.WithGuard("positive", func(_ context.Context, tc core.TransitionContext[orderState, orderEvent, orderData]) (bool, error) {
				return tc.Data.Amount > 0, nil
			}),
			core.WithGuard("vip_fast_track", func(_ context.Context, tc core.TransitionContext[orderState, orderEvent, orderData]) (bool, error) {
				return tc.Data.VIP, nil
			}),
			core.WithAction("charge", func(_ context.Context, tc core.TransitionContext[orderState, orderEvent, orderData]) error {
				trace = append(trace, "action:vip_charge:"+string(tc.To))
				return nil
			}),
		).
		Transition(statePending, eventPay, statePaid,
			core.WithGuard("positive", func(_ context.Context, tc core.TransitionContext[orderState, orderEvent, orderData]) (bool, error) {
				return tc.Data.Amount > 0, nil
			}),
			core.WithEffect("standard_charge", func(_ context.Context, _ core.TransitionContext[orderState, orderEvent, orderData]) error {
				trace = append(trace, "action:standard_charge")
				return nil
			}),
		).
		Transition(statePending, eventRetry, statePending,
			core.WithAction("log_retry", func(_ context.Context, _ core.TransitionContext[orderState, orderEvent, orderData]) error {
				trace = append(trace, "action:retry")
				return nil
			}),
		).
		Transition(statePending, eventCancel, stateCancelled).
		Transition(statePaid, eventShip, stateShipped).
		Build()
	if err != nil {
		t.Fatalf("unexpected build error: %v", err)
	}

	ctx := context.Background()

	// Check States sorted and ParseState/ParseEvent.
	expectedStates := []orderState{stateCancelled, statePaid, statePending, stateShipped}
	if !reflect.DeepEqual(m.States(), expectedStates) {
		t.Fatalf("unexpected states: %v", m.States())
	}
	if st, err := m.ParseState("paid"); err != nil || st != statePaid {
		t.Fatalf("ParseState failed: %v, %v", st, err)
	}
	if _, err := m.ParseState("nope"); !errors.Is(err, core.ErrUnknownState) {
		t.Fatalf("expected ErrUnknownState, got %v", err)
	}
	if ev, err := m.ParseEvent("ship"); err != nil || ev != eventShip {
		t.Fatalf("ParseEvent failed: %v, %v", ev, err)
	}
	if _, err := m.ParseEvent("nope"); !errors.Is(err, core.ErrUnknownEvent) {
		t.Fatalf("expected ErrUnknownEvent, got %v", err)
	}

	// PermittedEvents with Amount == 0 should exclude eventPay.
	permitted, err := m.PermittedEvents(ctx, statePending, orderData{Amount: 0})
	if err != nil {
		t.Fatalf("PermittedEvents error: %v", err)
	}
	if !reflect.DeepEqual(permitted, []orderEvent{eventCancel, eventRetry}) {
		t.Fatalf("unexpected permitted events: %v", permitted)
	}

	// CanFire with Amount > 0 and non-VIP matches second guarded branch.
	ok, err := m.CanFire(ctx, statePending, eventPay, orderData{Amount: 100})
	if err != nil || !ok {
		t.Fatalf("expected CanFire true, got %v, %v", ok, err)
	}
	if _, err := m.CanFire(ctx, orderState("unknown"), eventPay, orderData{}); !errors.Is(err, core.ErrUnknownState) {
		t.Fatalf("expected ErrUnknownState, got %v", err)
	}

	// Fire standard branch.
	res, err := m.Fire(ctx, statePending, eventPay, orderData{Amount: 100, VIP: false})
	if err != nil {
		t.Fatalf("Fire failed: %v", err)
	}
	if res.From != statePending || res.To != statePaid || !res.Changed {
		t.Fatalf("unexpected transition result: %+v", res)
	}
	wantTrace := []string{"exit:pending", "action:standard_charge", "enter:paid"}
	if !reflect.DeepEqual(trace, wantTrace) {
		t.Fatalf("unexpected hook execution order: got %v want %v", trace, wantTrace)
	}

	// Self-transition sets Changed = false and executes hooks/actions.
	trace = nil
	selfRes, err := m.Fire(ctx, statePending, eventRetry, orderData{})
	if err != nil {
		t.Fatalf("self-transition failed: %v", err)
	}
	if selfRes.Changed {
		t.Fatal("expected Changed=false on self-transition")
	}
	if !reflect.DeepEqual(trace, []string{"exit:pending", "action:retry"}) {
		t.Fatalf("unexpected self-transition trace: %v", trace)
	}

	// Guard rejection vs invalid transition vs unknown state.
	if _, err := m.Fire(ctx, statePending, eventPay, orderData{Amount: 0}); !errors.Is(err, core.ErrGuardRejected) {
		t.Fatalf("expected ErrGuardRejected, got %v", err)
	}
	if _, err := m.Fire(ctx, statePending, eventShip, orderData{}); !errors.Is(err, core.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition, got %v", err)
	}
	if _, err := m.Fire(ctx, orderState("missing"), eventPay, orderData{}); !errors.Is(err, core.ErrUnknownState) {
		t.Fatalf("expected ErrUnknownState, got %v", err)
	}
}

func TestMachineErrorPropagationAndImmutability(t *testing.T) {
	guardErr := errors.New("guard boom")
	hookErr := errors.New("hook boom")

	b := core.NewBuilder[string, string, struct{}]().
		Initial("a").
		Transition("a", "go", "b",
			core.WithGuard("err_guard", func(context.Context, core.TransitionContext[string, string, struct{}]) (bool, error) {
				return false, guardErr
			}),
		).
		Transition("a", "ok", "b",
			core.WithAction("err_action", func(context.Context, core.TransitionContext[string, string, struct{}]) error {
				return hookErr
			}),
		)

	m, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	// Mutating builder after Build() must not affect m.
	b.Final("c").WithoutReachabilityCheck()
	if m.HasState("c") {
		t.Fatal("machine mutated after Build()")
	}

	ctx := context.Background()
	if ok, err := m.CanFire(ctx, "a", "go", struct{}{}); ok || !errors.Is(err, guardErr) {
		t.Fatalf("expected guardErr, got ok=%v err=%v", ok, err)
	}
	if _, err := m.PermittedEvents(ctx, "a", struct{}{}); !errors.Is(err, guardErr) {
		t.Fatalf("expected guardErr from PermittedEvents, got %v", err)
	}
	if _, err := m.Fire(ctx, "a", "ok", struct{}{}); !errors.Is(err, hookErr) {
		t.Fatalf("expected hookErr from Fire, got %v", err)
	}
}

type ptrStringerState struct{ name string }

func (p *ptrStringerState) String() string { return p.name }

func TestTypedNilStringerSymbolNoPanic(t *testing.T) {
	var nilState *ptrStringerState
	active := &ptrStringerState{name: "active"}
	m, err := core.NewBuilder[*ptrStringerState, string, struct{}]().
		Initial(nilState).
		Transition(nilState, "go", active).
		Build()
	if err != nil {
		t.Fatalf("Build with typed-nil Stringer state panicked or failed: %v", err)
	}
	if name := m.StateName(nilState); name == "" {
		t.Fatal("expected non-empty fallback name for typed-nil Stringer state")
	}
}
