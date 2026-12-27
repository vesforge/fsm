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

// MemoryStore is a thread-safe in-memory implementation of Store for unit tests.
type MemoryStore struct {
	mu          sync.Mutex
	instances   map[entityKey]Instance
	transitions []TransitionRecord
}

// NewMemoryStore constructs an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		instances: make(map[entityKey]Instance),
	}
}

// Create inserts a new entity instance, returning ErrEntityAlreadyExists on conflict.
func (s *MemoryStore) Create(_ context.Context, inst Instance) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := entityKey{entityType: inst.EntityType, entityID: inst.EntityID}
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
func (s *MemoryStore) Transition(ctx context.Context, req TransitionRequest, txHook func(ctx context.Context, rec TransitionRecord) error) (Instance, TransitionRecord, error) {
	key := entityKey{entityType: req.EntityType, entityID: req.EntityID}

	s.mu.Lock()
	cur, ok := s.instances[key]
	if !ok {
		s.mu.Unlock()
		return Instance{}, TransitionRecord{}, fmt.Errorf("%w: %s/%s", ErrEntityNotFound, req.EntityType, req.EntityID)
	}
	if cur.Version != req.ExpectedVersion {
		s.mu.Unlock()
		return Instance{}, TransitionRecord{}, fmt.Errorf("%w: expected %d, got %d", ErrVersionConflict, req.ExpectedVersion, cur.Version)
	}

	nowUTC := req.Now.UTC()
	nextVersion := req.ExpectedVersion + 1

	nextMetadata := cloneMetadata(cur.Metadata)
	if req.UpdateInstanceMetadata {
		nextMetadata = cloneMetadata(req.InstanceMetadata)
	}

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
	s.mu.Unlock()

	if txHook != nil {
		hookRec := rec
		hookRec.Metadata = cloneMetadata(rec.Metadata)
		if err := txHook(ctx, hookRec); err != nil {
			return Instance{}, TransitionRecord{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	latest, ok := s.instances[key]
	if !ok {
		return Instance{}, TransitionRecord{}, fmt.Errorf("%w: %s/%s", ErrEntityNotFound, req.EntityType, req.EntityID)
	}
	if latest.Version != req.ExpectedVersion {
		return Instance{}, TransitionRecord{}, fmt.Errorf("%w: expected %d, got %d", ErrVersionConflict, req.ExpectedVersion, latest.Version)
	}

	s.instances[key] = updated
	s.transitions = append(s.transitions, rec)

	outInst := updated
	outInst.Metadata = cloneMetadata(updated.Metadata)
	outRec := rec
	outRec.Metadata = cloneMetadata(rec.Metadata)
	return outInst, outRec, nil
}

// Audit returns transition records matching q in deterministic order.
func (s *MemoryStore) Audit(_ context.Context, q AuditQuery) ([]TransitionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var filtered []TransitionRecord
	for _, rec := range s.transitions {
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

	sort.Slice(filtered, func(i, j int) bool {
		a, b := filtered[i], filtered[j]
		if q.Descending {
			if a.Version != b.Version {
				return a.Version > b.Version
			}
			if !a.CreatedAt.Equal(b.CreatedAt) {
				return a.CreatedAt.After(b.CreatedAt)
			}
			return a.ID > b.ID
		}
		if a.Version != b.Version {
			return a.Version < b.Version
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.ID < b.ID
	})

	if q.Offset > 0 {
		if q.Offset >= len(filtered) {
			return nil, nil
		}
		filtered = filtered[q.Offset:]
	}
	if q.Limit > 0 && len(filtered) > q.Limit {
		filtered = filtered[:q.Limit]
	}

	return filtered, nil
}
