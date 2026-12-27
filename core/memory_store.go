package core

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

type entityKey struct {
	entityType string
	entityID   string
}

type entityLock struct {
	mu   sync.Mutex
	refs int
}

type memoryTransition struct {
	seq uint64
	rec TransitionRecord
}

// MemoryStore is a thread-safe in-memory implementation of Store for unit tests.
type MemoryStore struct {
	mu          sync.Mutex
	keyLocks    map[entityKey]*entityLock
	instances   map[entityKey]Instance
	transitions []memoryTransition
	nextSeq     uint64
}

// NewMemoryStore constructs an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		keyLocks:  make(map[entityKey]*entityLock),
		instances: make(map[entityKey]Instance),
	}
}

func (s *MemoryStore) lockEntity(key entityKey) func() {
	s.mu.Lock()
	if s.keyLocks == nil {
		s.keyLocks = make(map[entityKey]*entityLock)
	}
	el, ok := s.keyLocks[key]
	if !ok {
		el = &entityLock{}
		s.keyLocks[key] = el
	}
	el.refs++
	s.mu.Unlock()

	el.mu.Lock()
	return func() {
		el.mu.Unlock()
		s.mu.Lock()
		el.refs--
		if el.refs == 0 {
			delete(s.keyLocks, key)
		}
		s.mu.Unlock()
	}
}

// Create inserts a new entity instance, returning ErrEntityAlreadyExists on conflict.
func (s *MemoryStore) Create(_ context.Context, inst Instance) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := entityKey{entityType: inst.EntityType, entityID: inst.EntityID}
	if s.instances == nil {
		s.instances = make(map[entityKey]Instance)
	}
	if _, exists := s.instances[key]; exists {
		return fmt.Errorf("%w: %s/%s", ErrEntityAlreadyExists, inst.EntityType, inst.EntityID)
	}

	stored := inst
	stored.Metadata = cloneMetadata(inst.Metadata)
	stored.CreatedAt = inst.CreatedAt.UTC()
	stored.UpdatedAt = inst.UpdatedAt.UTC()
	s.instances[key] = stored
	return nil
}

// Load fetches an entity instance by type and ID, returning ErrEntityNotFound if absent.
func (s *MemoryStore) Load(_ context.Context, entityType, entityID string) (Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	inst, ok := s.instances[entityKey{entityType: entityType, entityID: entityID}]
	if !ok {
		return Instance{}, fmt.Errorf("%w: %s/%s", ErrEntityNotFound, entityType, entityID)
	}
	inst.Metadata = cloneMetadata(inst.Metadata)
	return inst, nil
}

// Transition atomically updates the instance version/state and appends a TransitionRecord.
// Concurrent transitions on the same entity are serialized so only the winning goroutine
// executes txHook, and Load/Audit inside txHook observe the updated state and record.
// If txHook returns an error, both the instance update and audit entry are rolled back.
func (s *MemoryStore) Transition(ctx context.Context, req TransitionRequest, txHook TransitionHook) (TransitionResult, error) {
	key := entityKey{entityType: req.EntityType, entityID: req.EntityID}
	unlock := s.lockEntity(key)
	defer unlock()

	s.mu.Lock()
	cur, ok := s.instances[key]
	if !ok {
		s.mu.Unlock()
		return TransitionResult{}, fmt.Errorf("%w: %s/%s", ErrEntityNotFound, req.EntityType, req.EntityID)
	}
	if cur.Version != req.ExpectedVersion || (req.FromState != "" && cur.CurrentState != req.FromState) {
		s.mu.Unlock()
		return TransitionResult{}, fmt.Errorf("%w: expected %s@%d, got %s@%d", ErrVersionConflict, req.FromState, req.ExpectedVersion, cur.CurrentState, cur.Version)
	}

	nowUTC := req.Now.UTC()
	nextVersion := req.ExpectedVersion + 1

	nextMetadata := cloneMetadata(cur.Metadata)
	if req.UpdateInstanceMetadata {
		nextMetadata = cloneMetadata(req.InstanceMetadata)
	}

	prevInst := cur
	updated := Instance{
		EntityType:   cur.EntityType,
		EntityID:     cur.EntityID,
		CurrentState: req.ToState,
		Version:      nextVersion,
		Metadata:     nextMetadata,
		CreatedAt:    cur.CreatedAt,
		UpdatedAt:    nowUTC,
	}
	rec := TransitionRecord{
		ID:         req.TransitionID,
		EntityType: req.EntityType,
		EntityID:   req.EntityID,
		FromState:  req.FromState,
		Event:      req.Event,
		ToState:    req.ToState,
		Version:    nextVersion,
		Actor:      req.Actor,
		Reason:     req.Reason,
		Metadata:   cloneMetadata(req.TransitionMetadata),
		CreatedAt:  nowUTC,
	}

	s.nextSeq++
	seq := s.nextSeq
	s.instances[key] = updated
	s.transitions = append(s.transitions, memoryTransition{seq: seq, rec: rec})
	s.mu.Unlock()

	if txHook != nil {
		committed := false
		defer func() {
			if committed {
				return
			}
			s.mu.Lock()
			s.instances[key] = prevInst
			for i := len(s.transitions) - 1; i >= 0; i-- {
				if s.transitions[i].seq == seq {
					s.transitions = append(s.transitions[:i], s.transitions[i+1:]...)
					break
				}
			}
			s.mu.Unlock()
		}()
		hookRec := rec
		hookRec.Metadata = cloneMetadata(rec.Metadata)
		if err := txHook(ctx, hookRec); err != nil {
			return TransitionResult{}, err
		}
		committed = true
	}

	_, inExternalTx := TxFromContext(ctx)

	outInst := updated
	outInst.Metadata = cloneMetadata(updated.Metadata)
	outRec := rec
	outRec.Metadata = cloneMetadata(rec.Metadata)
	return TransitionResult{
		Instance:  outInst,
		Record:    outRec,
		Committed: !inExternalTx,
	}, nil
}

// Audit returns transition records matching q in deterministic order.
// When both EntityType and EntityID are provided, records are ordered by version.
// Otherwise, records are ordered by created_at and id.
func (s *MemoryStore) Audit(_ context.Context, q AuditQuery) ([]TransitionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var filtered []TransitionRecord
	for _, entry := range s.transitions {
		rec := entry.rec
		if q.EntityType != "" && rec.EntityType != q.EntityType {
			continue
		}
		if q.EntityID != "" && rec.EntityID != q.EntityID {
			continue
		}
		if q.AfterVersion > 0 && rec.Version <= q.AfterVersion {
			continue
		}
		copied := rec
		copied.Metadata = cloneMetadata(rec.Metadata)
		filtered = append(filtered, copied)
	}

	orderByVersion := q.EntityType != "" && q.EntityID != ""
	sort.Slice(filtered, func(i, j int) bool {
		a, b := filtered[i], filtered[j]
		if orderByVersion {
			if a.Version != b.Version {
				if q.Descending {
					return a.Version > b.Version
				}
				return a.Version < b.Version
			}
			if q.Descending {
				return a.ID > b.ID
			}
			return a.ID < b.ID
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			if q.Descending {
				return a.CreatedAt.After(b.CreatedAt)
			}
			return a.CreatedAt.Before(b.CreatedAt)
		}
		if q.Descending {
			return a.ID > b.ID
		}
		return a.ID < b.ID
	})

	if q.Offset > 0 {
		if q.Offset >= len(filtered) {
			return nil, nil
		}
		filtered = filtered[q.Offset:]
	}
	limit := q.Limit
	if limit <= 0 {
		limit = DefaultAuditLimit
	}
	if len(filtered) > limit {
		filtered = filtered[:limit]
	}

	return filtered, nil
}
