package core

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"sync"
)

type entityKey struct {
	entityType string
	entityID   string
}

type entityLock struct {
	sem  chan struct{}
	refs int
}

type memoryTransition struct {
	rec TransitionRecord
}

// MemoryStore is a thread-safe in-memory implementation of Store for unit tests.
type MemoryStore struct {
	mu          sync.Mutex
	keyLocks    map[entityKey]*entityLock
	instances   map[entityKey]Instance
	transitions []memoryTransition
}

// NewMemoryStore constructs an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		keyLocks:  make(map[entityKey]*entityLock),
		instances: make(map[entityKey]Instance),
	}
}

func (s *MemoryStore) lockEntity(ctx context.Context, key entityKey) (func(), error) {
	s.mu.Lock()
	if s.keyLocks == nil {
		s.keyLocks = make(map[entityKey]*entityLock)
	}
	el, ok := s.keyLocks[key]
	if !ok {
		el = &entityLock{sem: make(chan struct{}, 1)}
		s.keyLocks[key] = el
	}
	el.refs++
	s.mu.Unlock()

	release := func() {
		s.mu.Lock()
		el.refs--
		if el.refs == 0 {
			delete(s.keyLocks, key)
		}
		s.mu.Unlock()
	}

	select {
	case el.sem <- struct{}{}:
	case <-ctx.Done():
		release()
		return nil, ctx.Err()
	}
	return func() {
		<-el.sem
		release()
	}, nil
}

type memoryOverlayKey struct{}

type memoryOverlay struct {
	mu          sync.Mutex
	store       *MemoryStore
	closed      bool
	acquiring   map[entityKey]chan struct{}
	instances   map[entityKey]Instance
	transitions []memoryTransition
	heldKeys    map[entityKey]bool
	unlocks     []func()
}

func (s *MemoryStore) overlayFromContext(ctx context.Context) *memoryOverlay {
	if ctx == nil || IsTxCleared(ctx) {
		return nil
	}
	ov, ok := ctx.Value(memoryOverlayKey{}).(*memoryOverlay)
	if !ok || ov == nil || ov.store != s {
		return nil
	}
	ov.mu.Lock()
	closed := ov.closed
	ov.mu.Unlock()
	if closed {
		return nil
	}
	return ov
}

func (s *MemoryStore) acquireOverlayKey(ctx context.Context, ov *memoryOverlay, key entityKey) (bool, error) {
	for {
		ov.mu.Lock()
		if ov.closed {
			ov.mu.Unlock()
			return false, nil
		}
		if ov.heldKeys[key] {
			ov.mu.Unlock()
			return true, nil
		}
		if waitCh, busy := ov.acquiring[key]; busy {
			ov.mu.Unlock()
			select {
			case <-waitCh:
			case <-ctx.Done():
				return false, ctx.Err()
			}
			continue
		}
		if ov.acquiring == nil {
			ov.acquiring = make(map[entityKey]chan struct{})
		}
		waitCh := make(chan struct{})
		ov.acquiring[key] = waitCh
		ov.mu.Unlock()

		unlock, lockErr := s.lockEntity(ctx, key)

		ov.mu.Lock()
		delete(ov.acquiring, key)
		close(waitCh)
		if lockErr != nil {
			ov.mu.Unlock()
			return false, lockErr
		}
		if ov.closed {
			ov.mu.Unlock()
			unlock()
			return false, nil
		}
		ov.heldKeys[key] = true
		ov.unlocks = append(ov.unlocks, unlock)
		ov.mu.Unlock()
		return true, nil
	}
}

// InExternalTx reports whether ctx carries an active overlay for this store or
// a manual transaction attached via WithTx.
func (s *MemoryStore) InExternalTx(ctx context.Context) bool {
	return s.overlayFromContext(ctx) != nil || IsManualTxContext(ctx)
}

// Create inserts a new entity instance, returning ErrEntityAlreadyExists on conflict.
// When ctx carries an active transaction overlay for this store, the instance is staged
// in the overlay so concurrent readers cannot observe it before commit and rollback removes it.
func (s *MemoryStore) Create(ctx context.Context, inst Instance) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	key := entityKey{entityType: inst.EntityType, entityID: inst.EntityID}
	stored := inst
	stored.Metadata = cloneMetadata(inst.Metadata)
	stored.CreatedAt = inst.CreatedAt.UTC()
	stored.UpdatedAt = inst.UpdatedAt.UTC()

	if ov := s.overlayFromContext(ctx); ov != nil {
		acquired, acqErr := s.acquireOverlayKey(ctx, ov, key)
		if acqErr != nil {
			return acqErr
		}
		if acquired {
			ov.mu.Lock()
			if !ov.closed {
				_, existsOv := ov.instances[key]
				s.mu.Lock()
				_, existsStore := s.instances[key]
				s.mu.Unlock()
				if existsOv || existsStore {
					ov.mu.Unlock()
					return fmt.Errorf("%w: %s/%s", ErrEntityAlreadyExists, inst.EntityType, inst.EntityID)
				}
				ov.instances[key] = stored
				ov.mu.Unlock()
				return nil
			}
			ov.mu.Unlock()
		}
	}

	unlock, lockErr := s.lockEntity(ctx, key)
	if lockErr != nil {
		return lockErr
	}
	defer unlock()
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.instances == nil {
		s.instances = make(map[entityKey]Instance)
	}
	if _, exists := s.instances[key]; exists {
		return fmt.Errorf("%w: %s/%s", ErrEntityAlreadyExists, inst.EntityType, inst.EntityID)
	}
	s.instances[key] = stored
	return nil
}

// Load fetches an entity instance by type and ID, returning ErrEntityNotFound if absent.
func (s *MemoryStore) Load(ctx context.Context, entityType, entityID string) (Instance, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Instance{}, err
		}
	}
	key := entityKey{entityType: entityType, entityID: entityID}
	if ov := s.overlayFromContext(ctx); ov != nil {
		ov.mu.Lock()
		inst, ok := ov.instances[key]
		ov.mu.Unlock()
		if ok {
			inst.Metadata = cloneMetadata(inst.Metadata)
			return inst, nil
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	inst, ok := s.instances[key]
	if !ok {
		return Instance{}, fmt.Errorf("%w: %s/%s", ErrEntityNotFound, entityType, entityID)
	}
	inst.Metadata = cloneMetadata(inst.Metadata)
	return inst, nil
}

// Transition atomically updates the instance version/state and appends a TransitionRecord.
// Concurrent transitions on the same entity are serialized; uncommitted writes stay isolated
// in a per-transaction overlay until txHook succeeds so concurrent readers never see dirty state
// and re-entrant transitions on the same entity do not deadlock.
func (s *MemoryStore) Transition(ctx context.Context, req TransitionRequest, txHook TransitionHook) (TransitionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return TransitionResult{}, err
	}
	key := entityKey{entityType: req.EntityType, entityID: req.EntityID}
	parentOv := s.overlayFromContext(ctx)
	isRoot := parentOv == nil
	if !isRoot {
		acquired, acqErr := s.acquireOverlayKey(ctx, parentOv, key)
		if acqErr != nil {
			return TransitionResult{}, acqErr
		}
		if !acquired {
			isRoot = true
			parentOv = nil
		}
	}

	var (
		ov            *memoryOverlay
		updated       Instance
		rec           TransitionRecord
		prevInstances map[entityKey]Instance
		prevTrLen     int
	)
	for {
		if isRoot {
			unlock, lockErr := s.lockEntity(ctx, key)
			if lockErr != nil {
				return TransitionResult{}, lockErr
			}
			ov = &memoryOverlay{
				store:     s,
				instances: make(map[entityKey]Instance),
				heldKeys:  map[entityKey]bool{key: true},
				unlocks:   []func(){unlock},
			}
			defer func() {
				ov.mu.Lock()
				ov.closed = true
				unlocks := ov.unlocks
				ov.unlocks = nil
				ov.heldKeys = nil
				ov.mu.Unlock()
				for i := len(unlocks) - 1; i >= 0; i-- {
					unlocks[i]()
				}
			}()
		} else {
			ov = parentOv
		}

		ov.mu.Lock()
		if !isRoot && ov.closed {
			ov.mu.Unlock()
			isRoot = true
			parentOv = nil
			continue
		}

		var cur Instance
		var ok bool
		if staged, found := ov.instances[key]; found {
			cur, ok = staged, true
		} else {
			s.mu.Lock()
			cur, ok = s.instances[key]
			s.mu.Unlock()
		}
		if !ok {
			ov.mu.Unlock()
			return TransitionResult{}, fmt.Errorf("%w: %s/%s", ErrEntityNotFound, req.EntityType, req.EntityID)
		}
		if cur.Version != req.ExpectedVersion || cur.CurrentState != req.FromState {
			ov.mu.Unlock()
			return TransitionResult{}, fmt.Errorf("%w: expected %s@%d, got %s@%d", ErrVersionConflict, req.FromState, req.ExpectedVersion, cur.CurrentState, cur.Version)
		}

		nowUTC := req.Now.UTC()
		nextVersion := req.ExpectedVersion + 1

		nextMetadata := cloneMetadata(cur.Metadata)
		if req.UpdateInstanceMetadata {
			nextMetadata = cloneMetadata(req.InstanceMetadata)
		}

		updated = Instance{
			EntityType:   cur.EntityType,
			EntityID:     cur.EntityID,
			CurrentState: req.ToState,
			Version:      nextVersion,
			Metadata:     nextMetadata,
			CreatedAt:    cur.CreatedAt,
			UpdatedAt:    nowUTC,
		}
		rec = TransitionRecord{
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

		if txHook != nil {
			prevInstances = maps.Clone(ov.instances)
			prevTrLen = len(ov.transitions)
		}
		ov.instances[key] = updated
		ov.transitions = append(ov.transitions, memoryTransition{rec: rec})
		ov.mu.Unlock()
		break
	}

	if txHook != nil {
		hookCtx := context.WithValue(ctx, memoryOverlayKey{}, ov)
		hookRec := rec
		hookRec.Metadata = cloneMetadata(rec.Metadata)
		committed := false
		defer func() {
			if committed {
				return
			}
			ov.mu.Lock()
			if !ov.closed {
				ov.instances = prevInstances
				if prevTrLen <= len(ov.transitions) {
					clear(ov.transitions[prevTrLen:])
					ov.transitions = ov.transitions[:prevTrLen]
				}
			}
			ov.mu.Unlock()
		}()
		if err := txHook(hookCtx, hookRec); err != nil {
			return TransitionResult{}, err
		}
		committed = true
	}

	if isRoot {
		ov.mu.Lock()
		s.mu.Lock()
		for k, inst := range ov.instances {
			s.instances[k] = inst
		}
		s.transitions = append(s.transitions, ov.transitions...)
		s.mu.Unlock()
		ov.closed = true
		ov.instances = nil
		ov.transitions = nil
		ov.mu.Unlock()
	}

	outInst := updated
	outInst.Metadata = cloneMetadata(updated.Metadata)
	outRec := rec
	outRec.Metadata = cloneMetadata(rec.Metadata)
	return TransitionResult{
		Instance:  outInst,
		Record:    outRec,
		Committed: isRoot && !IsManualTxContext(ctx),
	}, nil
}

// Audit returns transition records matching q in deterministic order.
// When both EntityType and EntityID are provided, records are ordered by version.
// Otherwise, records are ordered by created_at and id.
func (s *MemoryStore) Audit(ctx context.Context, q AuditQuery) ([]TransitionRecord, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	combined := make([]memoryTransition, len(s.transitions))
	copy(combined, s.transitions)
	s.mu.Unlock()

	if ov := s.overlayFromContext(ctx); ov != nil {
		ov.mu.Lock()
		combined = append(combined, ov.transitions...)
		ov.mu.Unlock()
	}

	var filtered []TransitionRecord
	for _, entry := range combined {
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

	offset := min(q.Offset, MaxAuditOffset)
	if offset > 0 {
		if offset >= len(filtered) {
			return nil, nil
		}
		filtered = filtered[offset:]
	}
	limit := q.Limit
	if limit <= 0 {
		limit = DefaultAuditLimit
	} else if limit > MaxAuditLimit {
		limit = MaxAuditLimit
	}
	if len(filtered) > limit {
		filtered = filtered[:limit]
	}

	return filtered, nil
}
