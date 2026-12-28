package core

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"
)

// RunnerOption configures a transactional Runner.
type RunnerOption[S comparable, E comparable, C any] func(*Runner[S, E, C])

// WithRunnerClock sets the clock used for instance timestamps and transition IDs.
func WithRunnerClock[S comparable, E comparable, C any](c Clock) RunnerOption[S, E, C] {
	return func(r *Runner[S, E, C]) {
		if !isNilAny(c) {
			r.clock = c
		}
	}
}

// WithOnTransitionTx registers a hook executed inside the same transaction as the state update and audit insert.
func WithOnTransitionTx[S comparable, E comparable, C any](fn func(ctx context.Context, rec TransitionRecord, data C) error) RunnerOption[S, E, C] {
	return func(r *Runner[S, E, C]) {
		if fn != nil {
			r.onTransitionTx = append(r.onTransitionTx, fn)
		}
	}
}

// WithAfterCommit registers a hook executed after the transition commits.
// When Store.Transition commits its own transaction, hooks run immediately and any errors
// are joined with ErrAfterCommit while still returning the committed FireResult.
// When participating in an external transaction (Committed == false), hooks are deferred
// via WithAfterCommitScheduler; if no scheduler is configured, Fire returns ErrAfterCommitInExternalTx.
func WithAfterCommit[S comparable, E comparable, C any](fn func(ctx context.Context, rec TransitionRecord, data C) error) RunnerOption[S, E, C] {
	return func(r *Runner[S, E, C]) {
		if fn != nil {
			r.afterCommit = append(r.afterCommit, fn)
		}
	}
}

// WithAfterCommitScheduler registers a scheduler used to defer AfterCommit hooks
// when Store.Transition participates in an external transaction (Committed == false).
// It clears any validator previously installed by WithAfterCommitValidator.
func WithAfterCommitScheduler[S comparable, E comparable, C any](fn func(ctx context.Context, run func(context.Context) error) error) RunnerOption[S, E, C] {
	return func(r *Runner[S, E, C]) {
		r.afterCommitScheduler = fn
		r.afterCommitValidator = nil
	}
}

// WithAfterCommitValidator registers a preflight check invoked before any DB writes
// when AfterCommit hooks are configured and Fire runs inside an external transaction.
func WithAfterCommitValidator[S comparable, E comparable, C any](fn func(ctx context.Context) error) RunnerOption[S, E, C] {
	return func(r *Runner[S, E, C]) {
		r.afterCommitValidator = fn
	}
}

type externalTxDetector interface {
	InExternalTx(ctx context.Context) bool
}

type initOptions struct {
	metadata map[string]string
}

// InitOption configures Runner.Init.
type InitOption func(*initOptions)

// WithInitialMetadata attaches initial metadata to the newly created entity instance.
func WithInitialMetadata(md map[string]string) InitOption {
	return func(o *initOptions) {
		o.metadata = cloneMetadata(md)
	}
}

type fireOptions struct {
	hasExpectedVersion     bool
	expectedVersion        int64
	actor                  string
	reason                 string
	transitionMetadata     map[string]string
	instanceMetadata       map[string]string
	updateInstanceMetadata bool
}

// FireOption configures Runner.Fire.
type FireOption func(*fireOptions)

// WithExpectedVersion enforces an explicit optimistic lock version check before transitioning.
func WithExpectedVersion(v int64) FireOption {
	return func(o *fireOptions) {
		o.hasExpectedVersion = true
		o.expectedVersion = v
	}
}

// WithActor records the actor responsible for the transition in the audit log.
func WithActor(actor string) FireOption {
	return func(o *fireOptions) {
		o.actor = actor
	}
}

// WithReason records the transition reason in the audit log.
func WithReason(reason string) FireOption {
	return func(o *fireOptions) {
		o.reason = reason
	}
}

// WithTransitionMetadata attaches metadata to the immutable transition audit record.
func WithTransitionMetadata(md map[string]string) FireOption {
	return func(o *fireOptions) {
		o.transitionMetadata = cloneMetadata(md)
	}
}

// WithInstanceMetadata replaces the persisted instance metadata upon successful transition.
func WithInstanceMetadata(md map[string]string) FireOption {
	return func(o *fireOptions) {
		o.updateInstanceMetadata = true
		o.instanceMetadata = cloneMetadata(md)
	}
}

type auditOptions struct {
	afterVersion int64
	limit        int
	offset       int
	descending   bool
}

// AuditOption configures Runner.Audit.
type AuditOption func(*auditOptions)

// WithAuditLimit limits the maximum number of audit records returned.
func WithAuditLimit(n int) AuditOption {
	return func(o *auditOptions) {
		o.limit = n
	}
}

// WithAuditOffset sets the pagination offset for audit queries.
func WithAuditOffset(n int) AuditOption {
	return func(o *auditOptions) {
		o.offset = n
	}
}

// WithAfterVersion restricts audit results to records with version greater than v.
func WithAfterVersion(v int64) AuditOption {
	return func(o *auditOptions) {
		o.afterVersion = v
	}
}

// WithAuditDescending orders audit records newest-first when desc is true.
func WithAuditDescending(desc bool) AuditOption {
	return func(o *auditOptions) {
		o.descending = desc
	}
}

// Stateful represents a persisted entity instance paired with its typed machine state.
type Stateful[S comparable] struct {
	EntityType string
	EntityID   string
	State      S
	Version    int64
	Metadata   map[string]string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// FireResult contains the updated entity instance, audit record, and transition summary.
type FireResult[S comparable, E comparable] struct {
	Instance   Stateful[S]
	Transition TransitionRecord
	From       S
	Event      E
	To         S
	Changed    bool
}

// Runner orchestrates validated state transitions against a persistent Store.
type Runner[S comparable, E comparable, C any] struct {
	store                Store
	machine              *Machine[S, E, C]
	clock                Clock
	onTransitionTx       []func(ctx context.Context, rec TransitionRecord, data C) error
	afterCommit          []func(ctx context.Context, rec TransitionRecord, data C) error
	afterCommitScheduler func(ctx context.Context, run func(context.Context) error) error
	afterCommitValidator func(ctx context.Context) error
	idMu                 sync.Mutex
	idLastMs             uint64
	idCounter            uint16
}

// NewRunner constructs a transactional Runner bound to store and machine.
func NewRunner[S comparable, E comparable, C any](store Store, machine *Machine[S, E, C], opts ...RunnerOption[S, E, C]) (*Runner[S, E, C], error) {
	if isNilAny(store) {
		return nil, ErrNilStore
	}
	if machine == nil {
		return nil, ErrNilMachine
	}
	r := &Runner[S, E, C]{
		store:   store,
		machine: machine,
		clock:   RealClock{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r, nil
}

// Init creates a new entity instance at the machine's initial state with version 1.
// Init persists the initial state without invoking OnEnter hooks.
func (r *Runner[S, E, C]) Init(ctx context.Context, entityType, entityID string, opts ...InitOption) (Stateful[S], error) {
	if entityType == "" {
		return Stateful[S]{}, ErrEmptyEntityType
	}
	if entityID == "" {
		return Stateful[S]{}, ErrEmptyEntityID
	}

	var cfg initOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	initialState := r.machine.InitialState()
	now := r.clock.Now().UTC().Truncate(time.Microsecond)
	inst := Instance{
		EntityType:   entityType,
		EntityID:     entityID,
		CurrentState: r.machine.StateName(initialState),
		Version:      1,
		Metadata:     cloneMetadata(cfg.metadata),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := r.store.Create(ctx, inst); err != nil {
		return Stateful[S]{}, err
	}
	return Stateful[S]{
		EntityType: inst.EntityType,
		EntityID:   inst.EntityID,
		State:      initialState,
		Version:    inst.Version,
		Metadata:   cloneMetadata(inst.Metadata),
		CreatedAt:  inst.CreatedAt,
		UpdatedAt:  inst.UpdatedAt,
	}, nil
}

// Load retrieves an entity instance and parses its current state using the machine definition.
func (r *Runner[S, E, C]) Load(ctx context.Context, entityType, entityID string) (Stateful[S], error) {
	if entityType == "" {
		return Stateful[S]{}, ErrEmptyEntityType
	}
	if entityID == "" {
		return Stateful[S]{}, ErrEmptyEntityID
	}

	inst, err := r.store.Load(ctx, entityType, entityID)
	if err != nil {
		return Stateful[S]{}, err
	}
	st, err := r.machine.ParseState(inst.CurrentState)
	if err != nil {
		return Stateful[S]{}, err
	}

	return Stateful[S]{
		EntityType: inst.EntityType,
		EntityID:   inst.EntityID,
		State:      st,
		Version:    inst.Version,
		Metadata:   cloneMetadata(inst.Metadata),
		CreatedAt:  inst.CreatedAt,
		UpdatedAt:  inst.UpdatedAt,
	}, nil
}

// Fire transitions an entity instance atomically with optimistic locking and audit logging.
func (r *Runner[S, E, C]) Fire(ctx context.Context, entityType, entityID string, event E, data C, opts ...FireOption) (FireResult[S, E], error) {
	if entityType == "" {
		return FireResult[S, E]{}, ErrEmptyEntityType
	}
	if entityID == "" {
		return FireResult[S, E]{}, ErrEmptyEntityID
	}

	var cfg fireOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if len(r.afterCommit) > 0 {
		inTx := false
		if det, ok := r.store.(externalTxDetector); ok {
			inTx = det.InExternalTx(ctx)
		} else {
			_, inTx = TxFromContext(ctx)
		}
		if inTx {
			if r.afterCommitScheduler == nil {
				return FireResult[S, E]{}, ErrAfterCommitInExternalTx
			}
			if r.afterCommitValidator != nil {
				if vErr := r.afterCommitValidator(ctx); vErr != nil {
					return FireResult[S, E]{}, vErr
				}
			}
		}
	}

	inst, err := r.store.Load(ctx, entityType, entityID)
	if err != nil {
		return FireResult[S, E]{}, err
	}

	expectedVersion := inst.Version
	if cfg.hasExpectedVersion {
		if inst.Version != cfg.expectedVersion {
			return FireResult[S, E]{}, fmt.Errorf("%w: expected %d, got %d", ErrVersionConflict, cfg.expectedVersion, inst.Version)
		}
		expectedVersion = cfg.expectedVersion
	}

	fromState, err := r.machine.ParseState(inst.CurrentState)
	if err != nil {
		return FireResult[S, E]{}, err
	}

	plan, err := r.machine.Evaluate(ctx, fromState, event, data)
	if err != nil {
		return FireResult[S, E]{}, err
	}

	now := r.clock.Now().UTC().Truncate(time.Microsecond)
	transitionID, err := r.generateMonotonicID(now)
	if err != nil {
		return FireResult[S, E]{}, fmt.Errorf("fsm: generate transition id: %w", err)
	}

	req := TransitionRequest{
		TransitionID:           transitionID,
		EntityType:             entityType,
		EntityID:               entityID,
		FromState:              r.machine.StateName(plan.From),
		Event:                  r.machine.EventName(plan.Event),
		ToState:                r.machine.StateName(plan.To),
		ExpectedVersion:        expectedVersion,
		Actor:                  cfg.actor,
		Reason:                 cfg.reason,
		TransitionMetadata:     cloneMetadata(cfg.transitionMetadata),
		InstanceMetadata:       cloneMetadata(cfg.instanceMetadata),
		UpdateInstanceMetadata: cfg.updateInstanceMetadata,
		Now:                    now,
	}

	txHook := func(txCtx context.Context, rec TransitionRecord) error {
		if err := plan.RunEffects(txCtx); err != nil {
			return err
		}
		for _, hook := range r.onTransitionTx {
			recCopy := rec
			recCopy.Metadata = cloneMetadata(rec.Metadata)
			if err := hook(txCtx, recCopy, data); err != nil {
				return err
			}
		}
		return nil
	}

	trRes, err := r.store.Transition(ctx, req, txHook)
	if err != nil {
		return FireResult[S, E]{}, err
	}

	transitionCopy := trRes.Record
	transitionCopy.Metadata = cloneMetadata(trRes.Record.Metadata)
	fireResult := FireResult[S, E]{
		Instance: Stateful[S]{
			EntityType: trRes.Instance.EntityType,
			EntityID:   trRes.Instance.EntityID,
			State:      plan.To,
			Version:    trRes.Instance.Version,
			Metadata:   cloneMetadata(trRes.Instance.Metadata),
			CreatedAt:  trRes.Instance.CreatedAt,
			UpdatedAt:  trRes.Instance.UpdatedAt,
		},
		Transition: transitionCopy,
		From:       plan.From,
		Event:      plan.Event,
		To:         plan.To,
		Changed:    plan.Changed,
	}

	if len(r.afterCommit) > 0 {
		hooks := append([]func(ctx context.Context, rec TransitionRecord, data C) error(nil), r.afterCommit...)
		runHooks := func(postCtx context.Context) error {
			var hookErrs []error
			for _, hook := range hooks {
				recCopy := trRes.Record
				recCopy.Metadata = cloneMetadata(trRes.Record.Metadata)
				if hErr := hook(postCtx, recCopy, data); hErr != nil {
					hookErrs = append(hookErrs, hErr)
				}
			}
			if len(hookErrs) > 0 {
				return fmt.Errorf("%w: %w", ErrAfterCommit, errors.Join(hookErrs...))
			}
			return nil
		}

		if trRes.Committed {
			if hErr := runHooks(ctx); hErr != nil {
				return fireResult, hErr
			}
		} else {
			if r.afterCommitScheduler == nil {
				return FireResult[S, E]{}, ErrAfterCommitInExternalTx
			}
			if sErr := r.afterCommitScheduler(ctx, runHooks); sErr != nil {
				if errors.Is(sErr, ErrAfterCommit) {
					return fireResult, sErr
				}
				if errors.Is(sErr, ErrAfterCommitInExternalTx) {
					return FireResult[S, E]{}, sErr
				}
				return FireResult[S, E]{}, fmt.Errorf("%w: %w", ErrAfterCommit, sErr)
			}
		}
	}

	return fireResult, nil
}

// Audit queries transition audit records using the provided filters and sorting options.
func (r *Runner[S, E, C]) Audit(ctx context.Context, entityType, entityID string, opts ...AuditOption) ([]TransitionRecord, error) {
	var cfg auditOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return r.store.Audit(ctx, AuditQuery{
		EntityType:   entityType,
		EntityID:     entityID,
		AfterVersion: cfg.afterVersion,
		Limit:        cfg.limit,
		Offset:       cfg.offset,
		Descending:   cfg.descending,
	})
}

// generateMonotonicID generates a 32-hex-char time-ordered identifier (UUIDv7-style layout).
func (r *Runner[S, E, C]) generateMonotonicID(now time.Time) (string, error) {
	rawMs := now.UnixMilli()
	var ms uint64
	if rawMs > 0 {
		ms = uint64(rawMs)
	}

	r.idMu.Lock()
	if ms > r.idLastMs {
		r.idLastMs = ms
		r.idCounter = 0
	} else {
		if r.idCounter == 0x0fff {
			r.idLastMs++
			r.idCounter = 0
		} else {
			r.idCounter++
		}
		ms = r.idLastMs
	}
	seq := r.idCounter
	r.idMu.Unlock()

	var raw [16]byte
	binary.BigEndian.PutUint32(raw[0:4], uint32(ms>>16))
	binary.BigEndian.PutUint16(raw[4:6], uint16(ms))
	if _, err := rand.Read(raw[8:]); err != nil {
		return "", err
	}
	binary.BigEndian.PutUint16(raw[6:8], 0x7000|(seq&0x0fff))
	raw[8] = (raw[8] & 0x3f) | 0x80
	return hex.EncodeToString(raw[:]), nil
}
