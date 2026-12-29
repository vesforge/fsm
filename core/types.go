package core

import (
	"context"
	"errors"
	"maps"
	"strings"
	"time"
)

// Clock supplies the current time for transition timestamps and IDs.
type Clock interface {
	Now() time.Time
}

// RealClock returns wall-clock UTC time.
type RealClock struct{}

// Now returns the current UTC time.
func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

var (
	// ErrNilStore is returned when a Runner is constructed with a nil Store.
	ErrNilStore = errors.New("fsm: store is required")
	// ErrNilMachine is returned when a Runner is constructed with a nil Machine.
	ErrNilMachine = errors.New("fsm: machine is required")
	// ErrNoStates is returned when a machine has no registered states.
	ErrNoStates = errors.New("fsm: machine has no states")
	// ErrMissingInitialState is returned when no initial state was configured.
	ErrMissingInitialState = errors.New("fsm: initial state is required")
	// ErrMultipleInitialStates is returned when multiple distinct initial states were configured.
	ErrMultipleInitialStates = errors.New("fsm: multiple distinct initial states configured")
	// ErrEmptyStateName is returned when a state formats to an empty string.
	ErrEmptyStateName = errors.New("fsm: formatted state name must not be empty")
	// ErrEmptyEventName is returned when an event formats to an empty string.
	ErrEmptyEventName = errors.New("fsm: formatted event name must not be empty")
	// ErrDuplicateStateName is returned when two distinct states format to the same string.
	ErrDuplicateStateName = errors.New("fsm: duplicate formatted state name")
	// ErrDuplicateEventName is returned when two distinct events format to the same string.
	ErrDuplicateEventName = errors.New("fsm: duplicate formatted event name")
	// ErrDuplicateTransition is returned when multiple transitions share (from, event) without guards on all of them.
	ErrDuplicateTransition = errors.New("fsm: ambiguous duplicate transition")
	// ErrTransitionFromFinalState is returned when a final state has outgoing transitions.
	ErrTransitionFromFinalState = errors.New("fsm: final state cannot have outgoing transitions")
	// ErrUnreachableState is returned when a state cannot be reached from the initial state.
	ErrUnreachableState = errors.New("fsm: unreachable state")
	// ErrNilCallback is returned when a nil guard, action, or state hook is registered.
	ErrNilCallback = errors.New("fsm: callback must not be nil")
	// ErrUnknownState is returned when a state is not part of the machine definition.
	ErrUnknownState = errors.New("fsm: unknown state")
	// ErrUnknownEvent is returned when an event name is not part of the machine definition.
	ErrUnknownEvent = errors.New("fsm: unknown event")
	// ErrInvalidTransition is returned when no transition exists for (from, event).
	ErrInvalidTransition = errors.New("fsm: invalid transition")
	// ErrGuardRejected is returned when all candidate transitions are rejected by guards.
	ErrGuardRejected = errors.New("fsm: transition rejected by guard")
	// ErrVersionConflict is returned when an optimistic locking check fails.
	ErrVersionConflict = errors.New("fsm: optimistic lock version conflict")
	// ErrEntityNotFound is returned when the target entity instance does not exist.
	ErrEntityNotFound = errors.New("fsm: entity instance not found")
	// ErrEntityAlreadyExists is returned when initializing an entity that already exists.
	ErrEntityAlreadyExists = errors.New("fsm: entity instance already exists")
	// ErrEmptyEntityType is returned when an empty entity type is passed to Runner.
	ErrEmptyEntityType = errors.New("fsm: entity type is required")
	// ErrEmptyEntityID is returned when an empty entity ID is passed to Runner.
	ErrEmptyEntityID = errors.New("fsm: entity id is required")
	// ErrAfterCommit is returned when one or more AfterCommit hooks fail after the transition has already committed.
	ErrAfterCommit = errors.New("fsm: after-commit hook failed")
	// ErrNonTransactionalDBTX is returned by SQL stores when the DBTX in ctx is a raw *sql.DB, which cannot provide atomic transitions.
	ErrNonTransactionalDBTX = errors.New("fsm: active DBTX is a non-transactional *sql.DB; attach a *sql.Tx")
	// ErrAfterCommitInExternalTx is returned when AfterCommit hooks are registered during an external transaction without a scheduler.
	ErrAfterCommitInExternalTx = errors.New("fsm: after-commit hooks require a scheduler when participating in an external transaction")
)

// DefaultAuditLimit is the default maximum number of records returned by Audit when Limit <= 0.
const DefaultAuditLimit = 100

// MaxAuditLimit is the upper bound enforced on AuditQuery.Limit across all stores.
const MaxAuditLimit = 1000

// MaxAuditOffset is the upper bound enforced on AuditQuery.Offset across all stores.
// Larger offsets are clamped; use AfterVersion keyset pagination for deep paging.
const MaxAuditOffset = 100000

// ValidationError aggregates one or more validation failures from Builder.Validate or Builder.Build.
type ValidationError struct {
	Errors []error
}

// Error formats all aggregated validation errors.
func (e *ValidationError) Error() string {
	if e == nil || len(e.Errors) == 0 {
		return "fsm: invalid machine definition"
	}
	msgs := make([]string, 0, len(e.Errors))
	for _, err := range e.Errors {
		if err != nil {
			msgs = append(msgs, err.Error())
		}
	}
	if len(msgs) == 0 {
		return "fsm: invalid machine definition"
	}
	return strings.Join(msgs, "; ")
}

// Unwrap returns the underlying errors for errors.Is and errors.As matching.
func (e *ValidationError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return e.Errors
}

// Instance represents the persisted state of a single domain entity.
type Instance struct {
	EntityType   string
	EntityID     string
	CurrentState string
	Version      int64
	Metadata     map[string]string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// TransitionRecord represents an immutable audit log entry for an executed transition.
type TransitionRecord struct {
	ID         string
	EntityType string
	EntityID   string
	FromState  string
	Event      string
	ToState    string
	Version    int64
	Actor      string
	Reason     string
	Metadata   map[string]string
	CreatedAt  time.Time
}

// TransitionRequest describes an atomic state transition and audit insertion to persist.
type TransitionRequest struct {
	TransitionID           string
	EntityType             string
	EntityID               string
	FromState              string
	Event                  string
	ToState                string
	ExpectedVersion        int64
	Actor                  string
	Reason                 string
	TransitionMetadata     map[string]string
	InstanceMetadata       map[string]string
	UpdateInstanceMetadata bool
	Now                    time.Time
}

// AuditQuery filters and paginates transition audit records.
type AuditQuery struct {
	EntityType   string
	EntityID     string
	AfterVersion int64
	Limit        int
	Offset       int
	Descending   bool
}

// TransitionHook runs inside the active transaction after the state update and audit insert.
type TransitionHook func(ctx context.Context, rec TransitionRecord) error

// TransitionResult contains the persisted instance, audit record, and whether the store committed its own transaction.
type TransitionResult struct {
	Instance  Instance
	Record    TransitionRecord
	Committed bool
}

// Store persists entity state instances and immutable transition audit logs.
type Store interface {
	Create(ctx context.Context, inst Instance) error
	Load(ctx context.Context, entityType, entityID string) (Instance, error)
	Transition(ctx context.Context, req TransitionRequest, txHook TransitionHook) (TransitionResult, error)
	Audit(ctx context.Context, q AuditQuery) ([]TransitionRecord, error)
}

func cloneMetadata(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	return maps.Clone(src)
}
