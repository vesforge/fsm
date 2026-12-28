package core

import (
	"context"
	"fmt"
	"reflect"
	"sort"
)

// TransitionContext provides state, event, target state, and caller-supplied context data to guards and actions.
type TransitionContext[S comparable, E comparable, C any] struct {
	From  S
	Event E
	To    S
	Data  C
}

// GuardFunc decides whether a transition is permitted. Returning an error aborts evaluation.
type GuardFunc[S comparable, E comparable, C any] func(ctx context.Context, tc TransitionContext[S, E, C]) (bool, error)

// ActionFunc executes a side effect during a transition.
type ActionFunc[S comparable, E comparable, C any] func(ctx context.Context, tc TransitionContext[S, E, C]) error

// StateHookFunc executes when entering or exiting a state.
type StateHookFunc[S comparable, C any] func(ctx context.Context, state S, data C) error

type stateSpec[S comparable, C any] struct {
	isFinal bool
	onEnter []StateHookFunc[S, C]
	onExit  []StateHookFunc[S, C]
}

// StateOption configures a state registered on a Builder.
type StateOption[S comparable, C any] func(*stateSpec[S, C], *bool)

// WithOnEnter appends a hook executed whenever the state is entered.
func WithOnEnter[S comparable, C any](fn StateHookFunc[S, C]) StateOption[S, C] {
	return func(spec *stateSpec[S, C], hasNil *bool) {
		if fn == nil {
			*hasNil = true
			return
		}
		spec.onEnter = append(spec.onEnter, fn)
	}
}

// WithOnExit appends a hook executed whenever the state is exited.
func WithOnExit[S comparable, C any](fn StateHookFunc[S, C]) StateOption[S, C] {
	return func(spec *stateSpec[S, C], hasNil *bool) {
		if fn == nil {
			*hasNil = true
			return
		}
		spec.onExit = append(spec.onExit, fn)
	}
}

// AsFinal marks the state as terminal with no allowed outgoing transitions.
func AsFinal[S comparable, C any]() StateOption[S, C] {
	return func(spec *stateSpec[S, C], _ *bool) {
		spec.isFinal = true
	}
}

type guardEntry[S comparable, E comparable, C any] struct {
	name string
	fn   GuardFunc[S, E, C]
}

type actionEntry[S comparable, E comparable, C any] struct {
	name string
	fn   ActionFunc[S, E, C]
}

type transitionKey[S comparable, E comparable] struct {
	from  S
	event E
}

type transitionSpec[S comparable, E comparable, C any] struct {
	from        S
	event       E
	to          S
	guards      []guardEntry[S, E, C]
	actions     []actionEntry[S, E, C]
	hasNilGuard bool
}

// TransitionOption configures a transition registered on a Builder.
type TransitionOption[S comparable, E comparable, C any] func(*transitionSpec[S, E, C], *bool)

// WithGuard appends a guard predicate to a transition. Multiple guards evaluate with short-circuit AND.
// When multiple guarded transitions share (from, event), they are evaluated in registration order
// and the first matching transition wins.
func WithGuard[S comparable, E comparable, C any](name string, fn GuardFunc[S, E, C]) TransitionOption[S, E, C] {
	return func(spec *transitionSpec[S, E, C], hasNil *bool) {
		if fn == nil {
			*hasNil = true
			spec.hasNilGuard = true
			return
		}
		spec.guards = append(spec.guards, guardEntry[S, E, C]{name: name, fn: fn})
	}
}

// WithAction appends an action executed during a transition after OnExit and before OnEnter.
func WithAction[S comparable, E comparable, C any](name string, fn ActionFunc[S, E, C]) TransitionOption[S, E, C] {
	return func(spec *transitionSpec[S, E, C], hasNil *bool) {
		if fn == nil {
			*hasNil = true
			return
		}
		spec.actions = append(spec.actions, actionEntry[S, E, C]{name: name, fn: fn})
	}
}

// WithEffect is an alias for WithAction.
func WithEffect[S comparable, E comparable, C any](name string, fn ActionFunc[S, E, C]) TransitionOption[S, E, C] {
	return WithAction(name, fn)
}

// Builder constructs and validates an immutable Machine[S, E, C].
type Builder[S comparable, E comparable, C any] struct {
	hasInitial       bool
	initialConflict  bool
	initialState     S
	skipReachability bool
	hasNilCallback   bool
	states           map[S]*stateSpec[S, C]
	events           map[E]struct{}
	transitions      []transitionSpec[S, E, C]
}

// NewBuilder creates a new state machine builder.
func NewBuilder[S comparable, E comparable, C any]() *Builder[S, E, C] {
	return &Builder[S, E, C]{
		states: make(map[S]*stateSpec[S, C]),
		events: make(map[E]struct{}),
	}
}

func (b *Builder[S, E, C]) ensureState(state S) *stateSpec[S, C] {
	spec, ok := b.states[state]
	if !ok {
		spec = &stateSpec[S, C]{}
		b.states[state] = spec
	}
	return spec
}

// Initial sets the initial state of the machine. Calling Initial repeatedly with different states fails validation.
func (b *Builder[S, E, C]) Initial(state S) *Builder[S, E, C] {
	b.ensureState(state)
	if !b.hasInitial {
		b.hasInitial = true
		b.initialState = state
		return b
	}
	if b.initialState != state {
		b.initialConflict = true
	}
	return b
}

// State registers a state and applies any provided state options.
// Non-final sink states (states with no outgoing transitions) are allowed.
// Note that Runner.Init persists the initial state without invoking OnEnter hooks.
func (b *Builder[S, E, C]) State(state S, opts ...StateOption[S, C]) *Builder[S, E, C] {
	spec := b.ensureState(state)
	for _, opt := range opts {
		if opt != nil {
			opt(spec, &b.hasNilCallback)
		}
	}
	return b
}

// Final registers a terminal state that cannot have outgoing transitions.
func (b *Builder[S, E, C]) Final(state S, opts ...StateOption[S, C]) *Builder[S, E, C] {
	spec := b.ensureState(state)
	spec.isFinal = true
	for _, opt := range opts {
		if opt != nil {
			opt(spec, &b.hasNilCallback)
		}
	}
	return b
}

// OnEnter registers an entry hook on state.
func (b *Builder[S, E, C]) OnEnter(state S, fn StateHookFunc[S, C]) *Builder[S, E, C] {
	spec := b.ensureState(state)
	if fn == nil {
		b.hasNilCallback = true
		return b
	}
	spec.onEnter = append(spec.onEnter, fn)
	return b
}

// OnExit registers an exit hook on state.
func (b *Builder[S, E, C]) OnExit(state S, fn StateHookFunc[S, C]) *Builder[S, E, C] {
	spec := b.ensureState(state)
	if fn == nil {
		b.hasNilCallback = true
		return b
	}
	spec.onExit = append(spec.onExit, fn)
	return b
}

// Transition registers a transition from one state to another on event.
func (b *Builder[S, E, C]) Transition(from S, event E, to S, opts ...TransitionOption[S, E, C]) *Builder[S, E, C] {
	b.ensureState(from)
	b.ensureState(to)
	b.events[event] = struct{}{}

	spec := transitionSpec[S, E, C]{
		from:  from,
		event: event,
		to:    to,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&spec, &b.hasNilCallback)
		}
	}
	b.transitions = append(b.transitions, spec)
	return b
}

// WithoutReachabilityCheck disables BFS reachability verification during Validate and Build.
func (b *Builder[S, E, C]) WithoutReachabilityCheck() *Builder[S, E, C] {
	b.skipReachability = true
	return b
}

// Validate verifies all structural and semantic invariants of the machine definition.
func (b *Builder[S, E, C]) Validate() error {
	var errs []error

	if b.hasNilCallback {
		errs = append(errs, ErrNilCallback)
	}
	if !b.hasInitial {
		errs = append(errs, ErrMissingInitialState)
	}
	if b.initialConflict {
		errs = append(errs, ErrMultipleInitialStates)
	}
	if len(b.states) == 0 {
		errs = append(errs, ErrNoStates)
	}

	type namedState struct {
		state S
		name  string
	}
	sortedStates := make([]namedState, 0, len(b.states))
	for st := range b.states {
		sortedStates = append(sortedStates, namedState{state: st, name: formatSymbol(st)})
	}
	sort.Slice(sortedStates, func(i, j int) bool {
		return sortedStates[i].name < sortedStates[j].name
	})

	stateNames := make(map[string]S, len(b.states))
	dupStateReported := make(map[string]bool)
	for _, ns := range sortedStates {
		if ns.name == "" {
			errs = append(errs, ErrEmptyStateName)
			continue
		}
		if prev, exists := stateNames[ns.name]; exists && prev != ns.state {
			if !dupStateReported[ns.name] {
				dupStateReported[ns.name] = true
				errs = append(errs, fmt.Errorf("%w: %q", ErrDuplicateStateName, ns.name))
			}
			continue
		}
		stateNames[ns.name] = ns.state
	}

	type namedEvent struct {
		event E
		name  string
	}
	sortedEvents := make([]namedEvent, 0, len(b.events))
	for ev := range b.events {
		sortedEvents = append(sortedEvents, namedEvent{event: ev, name: formatSymbol(ev)})
	}
	sort.Slice(sortedEvents, func(i, j int) bool {
		return sortedEvents[i].name < sortedEvents[j].name
	})

	eventNames := make(map[string]E, len(b.events))
	dupEventReported := make(map[string]bool)
	for _, ne := range sortedEvents {
		if ne.name == "" {
			errs = append(errs, ErrEmptyEventName)
			continue
		}
		if prev, exists := eventNames[ne.name]; exists && prev != ne.event {
			if !dupEventReported[ne.name] {
				dupEventReported[ne.name] = true
				errs = append(errs, fmt.Errorf("%w: %q", ErrDuplicateEventName, ne.name))
			}
			continue
		}
		eventNames[ne.name] = ne.event
	}

	byKey := make(map[transitionKey[S, E]][]transitionSpec[S, E, C])
	var keys []transitionKey[S, E]
	adj := make(map[S][]S, len(b.states))
	finalViolationReported := make(map[S]bool)

	for _, tr := range b.transitions {
		if spec := b.states[tr.from]; spec != nil && spec.isFinal && !finalViolationReported[tr.from] {
			finalViolationReported[tr.from] = true
			errs = append(errs, fmt.Errorf("%w: %s", ErrTransitionFromFinalState, formatSymbol(tr.from)))
		}
		key := transitionKey[S, E]{from: tr.from, event: tr.event}
		if _, exists := byKey[key]; !exists {
			keys = append(keys, key)
		}
		byKey[key] = append(byKey[key], tr)
		adj[tr.from] = append(adj[tr.from], tr.to)
	}

	sort.Slice(keys, func(i, j int) bool {
		fi, fj := formatSymbol(keys[i].from), formatSymbol(keys[j].from)
		if fi != fj {
			return fi < fj
		}
		return formatSymbol(keys[i].event) < formatSymbol(keys[j].event)
	})

	dupReported := make(map[transitionKey[S, E]]bool)
	for _, key := range keys {
		group := byKey[key]
		if len(group) < 2 || dupReported[key] {
			continue
		}
		for _, tr := range group {
			if len(tr.guards) == 0 && !tr.hasNilGuard {
				dupReported[key] = true
				errs = append(errs, fmt.Errorf("%w: (%s, %s)", ErrDuplicateTransition, formatSymbol(key.from), formatSymbol(key.event)))
				break
			}
		}
	}

	if b.hasInitial && !b.skipReachability && len(b.states) > 0 {
		visited := make(map[S]bool, len(b.states))
		queue := []S{b.initialState}
		visited[b.initialState] = true

		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			for _, next := range adj[cur] {
				if !visited[next] {
					visited[next] = true
					queue = append(queue, next)
				}
			}
		}

		var unreachable []string
		for st := range b.states {
			if !visited[st] {
				unreachable = append(unreachable, formatSymbol(st))
			}
		}
		sort.Strings(unreachable)
		for _, name := range unreachable {
			errs = append(errs, fmt.Errorf("%w: %s", ErrUnreachableState, name))
		}
	}

	if len(errs) > 0 {
		return &ValidationError{Errors: errs}
	}
	return nil
}

// Build validates the builder configuration and returns an immutable Machine.
func (b *Builder[S, E, C]) Build() (*Machine[S, E, C], error) {
	if err := b.Validate(); err != nil {
		return nil, err
	}

	states := make(map[S]*stateSpec[S, C], len(b.states))
	stateNames := make(map[S]string, len(b.states))
	nameToState := make(map[string]S, len(b.states))
	sortedStates := make([]S, 0, len(b.states))

	for st, spec := range b.states {
		name := formatSymbol(st)
		cloned := &stateSpec[S, C]{
			isFinal: spec.isFinal,
			onEnter: append([]StateHookFunc[S, C](nil), spec.onEnter...),
			onExit:  append([]StateHookFunc[S, C](nil), spec.onExit...),
		}
		states[st] = cloned
		stateNames[st] = name
		nameToState[name] = st
		sortedStates = append(sortedStates, st)
	}
	sort.Slice(sortedStates, func(i, j int) bool {
		return stateNames[sortedStates[i]] < stateNames[sortedStates[j]]
	})

	eventNames := make(map[E]string, len(b.events))
	nameToEvent := make(map[string]E, len(b.events))
	for ev := range b.events {
		name := formatSymbol(ev)
		eventNames[ev] = name
		nameToEvent[name] = ev
	}

	transitions := make([]transitionSpec[S, E, C], 0, len(b.transitions))
	byKey := make(map[transitionKey[S, E]][]transitionSpec[S, E, C])
	fromEvents := make(map[S][]E)
	seenFromEvent := make(map[transitionKey[S, E]]bool)

	for _, tr := range b.transitions {
		cloned := transitionSpec[S, E, C]{
			from:    tr.from,
			event:   tr.event,
			to:      tr.to,
			guards:  append([]guardEntry[S, E, C](nil), tr.guards...),
			actions: append([]actionEntry[S, E, C](nil), tr.actions...),
		}
		transitions = append(transitions, cloned)
		key := transitionKey[S, E]{from: tr.from, event: tr.event}
		byKey[key] = append(byKey[key], cloned)
		if !seenFromEvent[key] {
			seenFromEvent[key] = true
			fromEvents[tr.from] = append(fromEvents[tr.from], tr.event)
		}
	}

	for st, evs := range fromEvents {
		sort.Slice(evs, func(i, j int) bool {
			return eventNames[evs[i]] < eventNames[evs[j]]
		})
		fromEvents[st] = evs
	}

	return &Machine[S, E, C]{
		initial:      b.initialState,
		states:       states,
		sortedStates: sortedStates,
		stateNames:   stateNames,
		nameToState:  nameToState,
		eventNames:   eventNames,
		nameToEvent:  nameToEvent,
		transitions:  transitions,
		byKey:        byKey,
		fromEvents:   fromEvents,
	}, nil
}

// Machine is an immutable, stateless, concurrency-safe finite state machine definition.
type Machine[S comparable, E comparable, C any] struct {
	initial      S
	states       map[S]*stateSpec[S, C]
	sortedStates []S
	stateNames   map[S]string
	nameToState  map[string]S
	eventNames   map[E]string
	nameToEvent  map[string]E
	transitions  []transitionSpec[S, E, C]
	byKey        map[transitionKey[S, E]][]transitionSpec[S, E, C]
	fromEvents   map[S][]E
}

// StepResult describes the outcome of a stateless Machine.Fire call.
type StepResult[S comparable, E comparable] struct {
	From    S
	Event   E
	To      S
	Changed bool
}

// TransitionPlan holds a validated transition target and deferred side-effect callbacks.
type TransitionPlan[S comparable, E comparable, C any] struct {
	From    S
	Event   E
	To      S
	Changed bool
	data    C
	onExit  []StateHookFunc[S, C]
	actions []actionEntry[S, E, C]
	onEnter []StateHookFunc[S, C]
}

// RunEffects executes OnExit(From), transition Actions, and OnEnter(To) hooks in order.
func (p TransitionPlan[S, E, C]) RunEffects(ctx context.Context) error {
	for _, fn := range p.onExit {
		if err := fn(ctx, p.From, p.data); err != nil {
			return err
		}
	}
	tc := TransitionContext[S, E, C]{
		From:  p.From,
		Event: p.Event,
		To:    p.To,
		Data:  p.data,
	}
	for _, act := range p.actions {
		if err := act.fn(ctx, tc); err != nil {
			return err
		}
	}
	for _, fn := range p.onEnter {
		if err := fn(ctx, p.To, p.data); err != nil {
			return err
		}
	}
	return nil
}

// InitialState returns the configured initial state.
func (m *Machine[S, E, C]) InitialState() S {
	return m.initial
}

// States returns all registered states sorted by formatted state name.
func (m *Machine[S, E, C]) States() []S {
	out := make([]S, len(m.sortedStates))
	copy(out, m.sortedStates)
	return out
}

// IsFinal reports whether state is registered as a terminal state.
func (m *Machine[S, E, C]) IsFinal(state S) bool {
	spec, ok := m.states[state]
	return ok && spec.isFinal
}

// HasState reports whether state is part of the machine.
func (m *Machine[S, E, C]) HasState(state S) bool {
	_, ok := m.states[state]
	return ok
}

// StateName returns the formatted string name for state.
func (m *Machine[S, E, C]) StateName(state S) string {
	if name, ok := m.stateNames[state]; ok {
		return name
	}
	return formatSymbol(state)
}

// EventName returns the formatted string name for event.
func (m *Machine[S, E, C]) EventName(event E) string {
	if name, ok := m.eventNames[event]; ok {
		return name
	}
	return formatSymbol(event)
}

// ParseState resolves a formatted state name back to its typed value.
func (m *Machine[S, E, C]) ParseState(name string) (S, error) {
	st, ok := m.nameToState[name]
	if !ok {
		var zero S
		return zero, fmt.Errorf("%w: %q", ErrUnknownState, name)
	}
	return st, nil
}

// ParseEvent resolves a formatted event name back to its typed value.
func (m *Machine[S, E, C]) ParseEvent(name string) (E, error) {
	ev, ok := m.nameToEvent[name]
	if !ok {
		var zero E
		return zero, fmt.Errorf("%w: %q", ErrUnknownEvent, name)
	}
	return ev, nil
}

// CanFire reports whether firing event from state from with data would succeed.
func (m *Machine[S, E, C]) CanFire(ctx context.Context, from S, event E, data C) (bool, error) {
	if !m.HasState(from) {
		return false, fmt.Errorf("%w: %s", ErrUnknownState, m.StateName(from))
	}
	candidates := m.byKey[transitionKey[S, E]{from: from, event: event}]
	if len(candidates) == 0 {
		return false, nil
	}
	for _, cand := range candidates {
		ok, err := evalGuards(ctx, cand, data)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}

// PermittedEvents returns all events from state from whose guards pass for data, sorted by EventName.
func (m *Machine[S, E, C]) PermittedEvents(ctx context.Context, from S, data C) ([]E, error) {
	if !m.HasState(from) {
		return nil, fmt.Errorf("%w: %s", ErrUnknownState, m.StateName(from))
	}
	events := m.fromEvents[from]
	if len(events) == 0 {
		return nil, nil
	}
	permitted := make([]E, 0, len(events))
	for _, ev := range events {
		ok, err := m.CanFire(ctx, from, ev, data)
		if err != nil {
			return nil, err
		}
		if ok {
			permitted = append(permitted, ev)
		}
	}
	return permitted, nil
}

// Evaluate validates the transition and guards for (from, event) without executing hooks or actions.
func (m *Machine[S, E, C]) Evaluate(ctx context.Context, from S, event E, data C) (TransitionPlan[S, E, C], error) {
	if !m.HasState(from) {
		return TransitionPlan[S, E, C]{}, fmt.Errorf("%w: %s", ErrUnknownState, m.StateName(from))
	}
	candidates := m.byKey[transitionKey[S, E]{from: from, event: event}]
	if len(candidates) == 0 {
		return TransitionPlan[S, E, C]{}, fmt.Errorf("%w: (%s, %s)", ErrInvalidTransition, m.StateName(from), m.EventName(event))
	}

	for _, cand := range candidates {
		ok, err := evalGuards(ctx, cand, data)
		if err != nil {
			return TransitionPlan[S, E, C]{}, err
		}
		if ok {
			var onExit []StateHookFunc[S, C]
			if fromSpec := m.states[cand.from]; fromSpec != nil {
				onExit = fromSpec.onExit
			}
			var onEnter []StateHookFunc[S, C]
			if toSpec := m.states[cand.to]; toSpec != nil {
				onEnter = toSpec.onEnter
			}
			return TransitionPlan[S, E, C]{
				From:    cand.from,
				Event:   cand.event,
				To:      cand.to,
				Changed: cand.from != cand.to,
				data:    data,
				onExit:  onExit,
				actions: cand.actions,
				onEnter: onEnter,
			}, nil
		}
	}

	return TransitionPlan[S, E, C]{}, fmt.Errorf("%w: (%s, %s)", ErrGuardRejected, m.StateName(from), m.EventName(event))
}

// Fire evaluates and executes a stateless transition, returning the transition outcome.
func (m *Machine[S, E, C]) Fire(ctx context.Context, from S, event E, data C) (StepResult[S, E], error) {
	plan, err := m.Evaluate(ctx, from, event, data)
	if err != nil {
		return StepResult[S, E]{}, err
	}
	if err := plan.RunEffects(ctx); err != nil {
		return StepResult[S, E]{}, err
	}
	return StepResult[S, E]{
		From:    plan.From,
		Event:   plan.Event,
		To:      plan.To,
		Changed: plan.Changed,
	}, nil
}

func evalGuards[S comparable, E comparable, C any](ctx context.Context, tr transitionSpec[S, E, C], data C) (bool, error) {
	if len(tr.guards) == 0 {
		return true, nil
	}
	tc := TransitionContext[S, E, C]{
		From:  tr.from,
		Event: tr.event,
		To:    tr.to,
		Data:  data,
	}
	for _, g := range tr.guards {
		ok, err := g.fn(ctx, tc)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func formatSymbol[T any](v T) string {
	if s, ok := any(v).(fmt.Stringer); ok && !isNilAny(v) {
		return s.String()
	}
	rv := reflect.ValueOf(v)
	if rv.IsValid() && rv.Kind() == reflect.String {
		return rv.String()
	}
	return fmt.Sprint(v)
}
