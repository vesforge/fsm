package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"
	"time"

	"github.com/vesforge/fsm/core"
)

var (
	_            core.Store = (*FSMStore)(nil)
	savepointSeq atomic.Uint64
)

// DefaultAuditLimit is the default maximum number of audit records returned when AuditQuery.Limit <= 0.
const DefaultAuditLimit = core.DefaultAuditLimit

// FSMStore implements core.Store for PostgreSQL.
type FSMStore struct {
	store *Store
}

// InExternalTx reports whether ctx carries an active transaction for this store.
func (f *FSMStore) InExternalTx(ctx context.Context) bool {
	return f.store.txOrNil(ctx) != nil
}

// ActiveTx returns the active transaction bound to ctx for this store, or nil.
func (f *FSMStore) ActiveTx(ctx context.Context) core.DBTX {
	return f.store.txOrNil(ctx)
}

// Create inserts a new entity instance, returning core.ErrEntityAlreadyExists on conflict.
func (f *FSMStore) Create(ctx context.Context, inst core.Instance) error {
	metaJSON, err := marshalMetadata(inst.Metadata)
	if err != nil {
		return fmt.Errorf("postgres: marshal instance metadata: %w", err)
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (
			entity_type, entity_id, current_state, version, metadata, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7)
		ON CONFLICT (entity_type, entity_id) DO NOTHING
	`, f.store.tableName("fsm_instances"))

	res, err := f.store.txOrDB(ctx).ExecContext(ctx, query,
		inst.EntityType,
		inst.EntityID,
		inst.CurrentState,
		inst.Version,
		metaJSON,
		inst.CreatedAt.UTC(),
		inst.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("postgres: create fsm instance: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("postgres: create rows affected: %w", err)
	}
	if affected == 0 {
		return fmt.Errorf("%w: %s/%s", core.ErrEntityAlreadyExists, inst.EntityType, inst.EntityID)
	}
	return nil
}

// Load retrieves an entity instance by type and ID, returning core.ErrEntityNotFound when absent.
func (f *FSMStore) Load(ctx context.Context, entityType, entityID string) (core.Instance, error) {
	query := fmt.Sprintf(`
		SELECT entity_type, entity_id, current_state, version, metadata, created_at, updated_at
		FROM %s
		WHERE entity_type = $1 AND entity_id = $2
	`, f.store.tableName("fsm_instances"))

	var (
		inst    core.Instance
		metaRaw []byte
	)
	err := f.store.txOrDB(ctx).QueryRowContext(ctx, query, entityType, entityID).Scan(
		&inst.EntityType,
		&inst.EntityID,
		&inst.CurrentState,
		&inst.Version,
		&metaRaw,
		&inst.CreatedAt,
		&inst.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return core.Instance{}, fmt.Errorf("%w: %s/%s", core.ErrEntityNotFound, entityType, entityID)
		}
		return core.Instance{}, fmt.Errorf("postgres: load fsm instance: %w", err)
	}

	inst.Metadata, err = unmarshalMetadata(metaRaw)
	if err != nil {
		return core.Instance{}, fmt.Errorf("postgres: unmarshal instance metadata: %w", err)
	}
	inst.CreatedAt = inst.CreatedAt.UTC()
	inst.UpdatedAt = inst.UpdatedAt.UTC()
	return inst, nil
}

// Transition atomically updates the instance state and version, inserts an immutable audit record,
// and invokes txHook inside the active transaction.
func (f *FSMStore) Transition(ctx context.Context, req core.TransitionRequest, txHook core.TransitionHook) (_ core.TransitionResult, retErr error) {
	activeTx := f.store.txOrNil(ctx)
	var (
		dbtx       core.DBTX
		hookCtx    context.Context
		ownedTx    *sql.Tx
		spName     string
		spReleased bool
	)
	if activeTx == nil {
		tx, err := f.store.db.BeginTx(ctx, nil)
		if err != nil {
			return core.TransitionResult{}, fmt.Errorf("postgres: begin transition tx: %w", err)
		}
		ownedTx = tx
		defer func() { _ = ownedTx.Rollback() }()
		dbtx = tx
		hookCtx = f.store.withOwnedTx(core.WithScopedTx(ctx, tx, f.store.db), tx)
	} else {
		dbtx = activeTx
		if core.IsManualTxContext(ctx) {
			hookCtx = ctx
		} else {
			hookCtx = core.WithScopedTx(ctx, activeTx, f.store.db)
		}
		if _, isRawDB := activeTx.(*sql.DB); isRawDB {
			return core.TransitionResult{}, core.ErrNonTransactionalDBTX
		}
		spName = fmt.Sprintf("vesforge_fsm_sp_%d", savepointSeq.Add(1))
		if _, err := dbtx.ExecContext(ctx, "SAVEPOINT "+spName); err != nil {
			return core.TransitionResult{}, fmt.Errorf("postgres: create savepoint: %w", err)
		}
		defer func() {
			if spReleased {
				return
			}
			rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if _, err := dbtx.ExecContext(rbCtx, "ROLLBACK TO SAVEPOINT "+spName); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("rollback to savepoint: %w", err))
			}
			if _, err := dbtx.ExecContext(rbCtx, "RELEASE SAVEPOINT "+spName); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("release savepoint after rollback: %w", err))
			}
		}()
	}

	nowUTC := req.Now.UTC()
	instancesTable := f.store.tableName("fsm_instances")

	var (
		metaRaw   []byte
		createdAt time.Time
		updateErr error
	)
	if req.UpdateInstanceMetadata {
		instMetaJSON, err := marshalMetadata(req.InstanceMetadata)
		if err != nil {
			return core.TransitionResult{}, fmt.Errorf("postgres: marshal instance metadata: %w", err)
		}
		query := fmt.Sprintf(`
			UPDATE %s
			SET current_state = $1,
			    version = version + 1,
			    updated_at = $2,
			    metadata = $3::jsonb
			WHERE entity_type = $4 AND entity_id = $5 AND version = $6 AND current_state = $7
			RETURNING metadata, created_at
		`, instancesTable)
		updateErr = dbtx.QueryRowContext(ctx, query,
			req.ToState,
			nowUTC,
			instMetaJSON,
			req.EntityType,
			req.EntityID,
			req.ExpectedVersion,
			req.FromState,
		).Scan(&metaRaw, &createdAt)
	} else {
		query := fmt.Sprintf(`
			UPDATE %s
			SET current_state = $1,
			    version = version + 1,
			    updated_at = $2
			WHERE entity_type = $3 AND entity_id = $4 AND version = $5 AND current_state = $6
			RETURNING metadata, created_at
		`, instancesTable)
		updateErr = dbtx.QueryRowContext(ctx, query,
			req.ToState,
			nowUTC,
			req.EntityType,
			req.EntityID,
			req.ExpectedVersion,
			req.FromState,
		).Scan(&metaRaw, &createdAt)
	}

	if updateErr != nil {
		if errors.Is(updateErr, sql.ErrNoRows) {
			var exists int
			checkQuery := fmt.Sprintf(`SELECT 1 FROM %s WHERE entity_type = $1 AND entity_id = $2`, instancesTable)
			checkErr := dbtx.QueryRowContext(ctx, checkQuery, req.EntityType, req.EntityID).Scan(&exists)
			if errors.Is(checkErr, sql.ErrNoRows) {
				return core.TransitionResult{}, fmt.Errorf("%w: %s/%s", core.ErrEntityNotFound, req.EntityType, req.EntityID)
			}
			if checkErr != nil {
				return core.TransitionResult{}, fmt.Errorf("postgres: check fsm instance existence: %w", checkErr)
			}
			return core.TransitionResult{}, fmt.Errorf("%w: %s/%s expected version %d", core.ErrVersionConflict, req.EntityType, req.EntityID, req.ExpectedVersion)
		}
		return core.TransitionResult{}, fmt.Errorf("postgres: update fsm instance: %w", updateErr)
	}

	instMetadata, err := unmarshalMetadata(metaRaw)
	if err != nil {
		return core.TransitionResult{}, fmt.Errorf("postgres: unmarshal updated instance metadata: %w", err)
	}

	nextVersion := req.ExpectedVersion + 1
	updatedInst := core.Instance{
		EntityType:   req.EntityType,
		EntityID:     req.EntityID,
		CurrentState: req.ToState,
		Version:      nextVersion,
		Metadata:     instMetadata,
		CreatedAt:    createdAt.UTC(),
		UpdatedAt:    nowUTC,
	}

	transMetaJSON, err := marshalMetadata(req.TransitionMetadata)
	if err != nil {
		return core.TransitionResult{}, fmt.Errorf("postgres: marshal transition metadata: %w", err)
	}

	insertQuery := fmt.Sprintf(`
		INSERT INTO %s (
			id, entity_type, entity_id, from_state, event, to_state,
			version, actor, reason, metadata, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, $11)
	`, f.store.tableName("fsm_transitions"))

	if _, err := dbtx.ExecContext(ctx, insertQuery,
		req.TransitionID,
		req.EntityType,
		req.EntityID,
		req.FromState,
		req.Event,
		req.ToState,
		nextVersion,
		req.Actor,
		req.Reason,
		transMetaJSON,
		nowUTC,
	); err != nil {
		return core.TransitionResult{}, fmt.Errorf("postgres: insert transition record: %w", err)
	}

	rec := core.TransitionRecord{
		ID:         req.TransitionID,
		EntityType: req.EntityType,
		EntityID:   req.EntityID,
		FromState:  req.FromState,
		Event:      req.Event,
		ToState:    req.ToState,
		Version:    nextVersion,
		Actor:      req.Actor,
		Reason:     req.Reason,
		Metadata:   maps.Clone(req.TransitionMetadata),
		CreatedAt:  nowUTC,
	}

	if txHook != nil {
		hookRec := rec
		hookRec.Metadata = maps.Clone(rec.Metadata)
		if err := txHook(hookCtx, hookRec); err != nil {
			return core.TransitionResult{}, err
		}
	}

	if spName != "" {
		if _, err := dbtx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); err != nil {
			return core.TransitionResult{}, fmt.Errorf("postgres: release savepoint: %w", err)
		}
		spReleased = true
	}

	if ownedTx != nil {
		if err := ownedTx.Commit(); err != nil {
			return core.TransitionResult{}, fmt.Errorf("postgres: commit transition tx: %w", err)
		}
	}

	return core.TransitionResult{
		Instance:  updatedInst,
		Record:    rec,
		Committed: ownedTx != nil,
	}, nil
}

// Audit queries immutable transition audit records matching q.
func (f *FSMStore) Audit(ctx context.Context, q core.AuditQuery) ([]core.TransitionRecord, error) {
	var (
		clauses []string
		args    []any
	)
	nextArg := func(val any) string {
		args = append(args, val)
		return fmt.Sprintf("$%d", len(args))
	}

	if q.EntityType != "" {
		clauses = append(clauses, "entity_type = "+nextArg(q.EntityType))
	}
	if q.EntityID != "" {
		clauses = append(clauses, "entity_id = "+nextArg(q.EntityID))
	}
	if q.AfterVersion > 0 {
		clauses = append(clauses, "version > "+nextArg(q.AfterVersion))
	}

	var b strings.Builder
	fmt.Fprintf(&b, `
		SELECT id, entity_type, entity_id, from_state, event, to_state,
		       version, actor, reason, metadata, created_at
		FROM %s
	`, f.store.tableName("fsm_transitions"))

	if len(clauses) > 0 {
		b.WriteString(" WHERE ")
		b.WriteString(strings.Join(clauses, " AND "))
	}

	dir := "ASC"
	if q.Descending {
		dir = "DESC"
	}
	if q.EntityType != "" && q.EntityID != "" {
		fmt.Fprintf(&b, " ORDER BY version %s", dir)
	} else {
		fmt.Fprintf(&b, " ORDER BY created_at %s, id %s", dir, dir)
	}

	limit := q.Limit
	if limit <= 0 {
		limit = DefaultAuditLimit
	} else if limit > core.MaxAuditLimit {
		limit = core.MaxAuditLimit
	}
	b.WriteString(" LIMIT ")
	b.WriteString(nextArg(limit))

	if q.Offset > 0 {
		b.WriteString(" OFFSET ")
		b.WriteString(nextArg(min(q.Offset, core.MaxAuditOffset)))
	}

	rows, err := f.store.txOrDB(ctx).QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("postgres: query audit log: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var records []core.TransitionRecord
	for rows.Next() {
		rec, err := scanTransitionRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("postgres: scan transition record: %w", err)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate transition records: %w", err)
	}
	return records, nil
}

func scanTransitionRecord(rows *sql.Rows) (core.TransitionRecord, error) {
	var (
		rec     core.TransitionRecord
		metaRaw []byte
	)
	if err := rows.Scan(
		&rec.ID,
		&rec.EntityType,
		&rec.EntityID,
		&rec.FromState,
		&rec.Event,
		&rec.ToState,
		&rec.Version,
		&rec.Actor,
		&rec.Reason,
		&metaRaw,
		&rec.CreatedAt,
	); err != nil {
		return core.TransitionRecord{}, err
	}
	var err error
	rec.Metadata, err = unmarshalMetadata(metaRaw)
	if err != nil {
		return core.TransitionRecord{}, err
	}
	rec.CreatedAt = rec.CreatedAt.UTC()
	return rec, nil
}

func marshalMetadata(md map[string]string) (string, error) {
	if len(md) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(md)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func unmarshalMetadata(raw []byte) (map[string]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var md map[string]string
	if err := json.Unmarshal(raw, &md); err != nil {
		return nil, err
	}
	if len(md) == 0 {
		return nil, nil
	}
	return md, nil
}
