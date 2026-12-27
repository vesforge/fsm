package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/vesforge/fsm/core"
)

var _ core.Store = (*FSMStore)(nil)

const defaultAuditLimit = 100

// FSMStore implements core.Store for MySQL 8+.
type FSMStore struct {
	store *Store
}

// Create persists a new entity instance, returning core.ErrEntityAlreadyExists on duplicate key.
func (s *FSMStore) Create(ctx context.Context, inst core.Instance) error {
	metaJSON, err := marshalMetadata(inst.Metadata)
	if err != nil {
		return fmt.Errorf("mysql: marshal instance metadata: %w", err)
	}

	query := fmt.Sprintf(`
		INSERT IGNORE INTO %s (
			entity_type, entity_id, current_state, version, metadata, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)
	`, s.store.tableName("fsm_instances"))

	res, err := s.store.txOrDB(ctx).ExecContext(ctx, query,
		inst.EntityType,
		inst.EntityID,
		inst.CurrentState,
		inst.Version,
		metaJSON,
		inst.CreatedAt.UTC(),
		inst.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("mysql: create fsm instance: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("mysql: create fsm instance rows affected: %w", err)
	}
	if affected == 0 {
		return fmt.Errorf("%w: %s/%s", core.ErrEntityAlreadyExists, inst.EntityType, inst.EntityID)
	}
	return nil
}

// Load retrieves an entity instance by entityType and entityID, returning core.ErrEntityNotFound if absent.
func (s *FSMStore) Load(ctx context.Context, entityType, entityID string) (core.Instance, error) {
	query := fmt.Sprintf(`
		SELECT entity_type, entity_id, current_state, version, metadata, created_at, updated_at
		FROM %s
		WHERE entity_type = ? AND entity_id = ?
	`, s.store.tableName("fsm_instances"))

	var (
		inst        core.Instance
		metadataRaw []byte
	)
	err := s.store.txOrDB(ctx).QueryRowContext(ctx, query, entityType, entityID).Scan(
		&inst.EntityType,
		&inst.EntityID,
		&inst.CurrentState,
		&inst.Version,
		&metadataRaw,
		&inst.CreatedAt,
		&inst.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return core.Instance{}, fmt.Errorf("%w: %s/%s", core.ErrEntityNotFound, entityType, entityID)
	}
	if err != nil {
		return core.Instance{}, fmt.Errorf("mysql: load fsm instance: %w", err)
	}

	md, err := unmarshalMetadata(metadataRaw)
	if err != nil {
		return core.Instance{}, fmt.Errorf("mysql: unmarshal instance metadata: %w", err)
	}
	inst.Metadata = md
	inst.CreatedAt = inst.CreatedAt.UTC()
	inst.UpdatedAt = inst.UpdatedAt.UTC()
	return inst, nil
}

// Transition atomically updates the entity instance with optimistic locking, inserts an audit record,
// and invokes txHook inside the active transaction before committing.
func (s *FSMStore) Transition(ctx context.Context, req core.TransitionRequest, txHook func(ctx context.Context, rec core.TransitionRecord) error) (core.Instance, core.TransitionRecord, error) {
	activeTx := s.store.txOrNil(ctx)
	var (
		dbtx    core.DBTX
		hookCtx context.Context
		tx      *sql.Tx
	)
	if activeTx == nil {
		var err error
		tx, err = s.store.db.BeginTx(ctx, nil)
		if err != nil {
			return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: begin transition tx: %w", err)
		}
		defer func() { _ = tx.Rollback() }()
		dbtx = tx
		hookCtx = core.WithTx(ctx, tx)
	} else {
		dbtx = activeTx
		hookCtx = ctx
	}

	nowUTC := req.Now.UTC()
	instancesTable := s.store.tableName("fsm_instances")
	transitionsTable := s.store.tableName("fsm_transitions")

	var (
		res sql.Result
		err error
	)
	if req.UpdateInstanceMetadata {
		instMetaJSON, marshalErr := marshalMetadata(req.InstanceMetadata)
		if marshalErr != nil {
			return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: marshal instance metadata: %w", marshalErr)
		}
		updateQuery := fmt.Sprintf(`
			UPDATE %s
			SET current_state = ?, version = version + 1, updated_at = ?, metadata = ?
			WHERE entity_type = ? AND entity_id = ? AND version = ?
		`, instancesTable)
		res, err = dbtx.ExecContext(ctx, updateQuery,
			req.ToState,
			nowUTC,
			instMetaJSON,
			req.EntityType,
			req.EntityID,
			req.ExpectedVersion,
		)
	} else {
		updateQuery := fmt.Sprintf(`
			UPDATE %s
			SET current_state = ?, version = version + 1, updated_at = ?
			WHERE entity_type = ? AND entity_id = ? AND version = ?
		`, instancesTable)
		res, err = dbtx.ExecContext(ctx, updateQuery,
			req.ToState,
			nowUTC,
			req.EntityType,
			req.EntityID,
			req.ExpectedVersion,
		)
	}
	if err != nil {
		return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: update fsm instance: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: transition rows affected: %w", err)
	}
	if affected == 0 {
		var exists int
		existsQuery := fmt.Sprintf(`
			SELECT 1
			FROM %s
			WHERE entity_type = ? AND entity_id = ?
		`, instancesTable)
		existsErr := dbtx.QueryRowContext(ctx, existsQuery, req.EntityType, req.EntityID).Scan(&exists)
		if errors.Is(existsErr, sql.ErrNoRows) {
			return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("%w: %s/%s", core.ErrEntityNotFound, req.EntityType, req.EntityID)
		}
		if existsErr != nil {
			return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: check fsm instance existence: %w", existsErr)
		}
		return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("%w: expected %d for %s/%s", core.ErrVersionConflict, req.ExpectedVersion, req.EntityType, req.EntityID)
	}

	var (
		instMetaRaw []byte
		createdAt   time.Time
	)
	selectQuery := fmt.Sprintf(`
		SELECT metadata, created_at
		FROM %s
		WHERE entity_type = ? AND entity_id = ?
	`, instancesTable)
	if err := dbtx.QueryRowContext(ctx, selectQuery, req.EntityType, req.EntityID).Scan(&instMetaRaw, &createdAt); err != nil {
		return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: reload fsm instance: %w", err)
	}

	instMetadata, err := unmarshalMetadata(instMetaRaw)
	if err != nil {
		return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: unmarshal instance metadata: %w", err)
	}

	nextVersion := req.ExpectedVersion + 1
	inst := core.Instance{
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
		return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: marshal transition metadata: %w", err)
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

	insertQuery := fmt.Sprintf(`
		INSERT INTO %s (
			id, entity_type, entity_id, from_state, event, to_state,
			version, actor, reason, metadata, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, transitionsTable)
	if _, err := dbtx.ExecContext(ctx, insertQuery,
		rec.ID,
		rec.EntityType,
		rec.EntityID,
		rec.FromState,
		rec.Event,
		rec.ToState,
		rec.Version,
		rec.Actor,
		rec.Reason,
		transMetaJSON,
		nowUTC,
	); err != nil {
		return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: insert fsm transition: %w", err)
	}

	if txHook != nil {
		hookRec := rec
		hookRec.Metadata = maps.Clone(rec.Metadata)
		if err := txHook(hookCtx, hookRec); err != nil {
			return core.Instance{}, core.TransitionRecord{}, err
		}
	}

	if tx != nil {
		if err := tx.Commit(); err != nil {
			return core.Instance{}, core.TransitionRecord{}, fmt.Errorf("mysql: commit transition tx: %w", err)
		}
	}

	return inst, rec, nil
}

// Audit queries immutable transition audit records matching q.
func (s *FSMStore) Audit(ctx context.Context, q core.AuditQuery) ([]core.TransitionRecord, error) {
	var (
		conditions []string
		args       []any
	)
	if q.EntityType != "" {
		conditions = append(conditions, "entity_type = ?")
		args = append(args, q.EntityType)
	}
	if q.EntityID != "" {
		conditions = append(conditions, "entity_id = ?")
		args = append(args, q.EntityID)
	}
	if q.AfterVersion > 0 {
		conditions = append(conditions, "version > ?")
		args = append(args, q.AfterVersion)
	}

	whereClause := ""
	if len(conditions) > 0 {
		whereClause = "WHERE " + strings.Join(conditions, " AND ")
	}

	orderDir := "ASC"
	if q.Descending {
		orderDir = "DESC"
	}

	limit := q.Limit
	if limit <= 0 {
		limit = defaultAuditLimit
	}
	args = append(args, limit)

	offsetClause := ""
	if q.Offset > 0 {
		offsetClause = " OFFSET ?"
		args = append(args, q.Offset)
	}

	query := fmt.Sprintf(`
		SELECT id, entity_type, entity_id, from_state, event, to_state,
		       version, actor, reason, metadata, created_at
		FROM %s
		%s
		ORDER BY version %s, created_at %s, id %s
		LIMIT ?%s
	`, s.store.tableName("fsm_transitions"), whereClause, orderDir, orderDir, orderDir, offsetClause)

	rows, err := s.store.txOrDB(ctx).QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("mysql: query fsm audit: %w", err)
	}

	var records []core.TransitionRecord
	for rows.Next() {
		rec, scanErr := scanTransitionRecord(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("mysql: scan transition record: %w", scanErr)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("mysql: iterate transition records: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("mysql: close transition rows: %w", err)
	}
	return records, nil
}

func scanTransitionRecord(rows *sql.Rows) (core.TransitionRecord, error) {
	var (
		rec         core.TransitionRecord
		metadataRaw []byte
	)
	err := rows.Scan(
		&rec.ID,
		&rec.EntityType,
		&rec.EntityID,
		&rec.FromState,
		&rec.Event,
		&rec.ToState,
		&rec.Version,
		&rec.Actor,
		&rec.Reason,
		&metadataRaw,
		&rec.CreatedAt,
	)
	if err != nil {
		return core.TransitionRecord{}, err
	}
	md, err := unmarshalMetadata(metadataRaw)
	if err != nil {
		return core.TransitionRecord{}, err
	}
	rec.Metadata = md
	rec.CreatedAt = rec.CreatedAt.UTC()
	return rec, nil
}

func marshalMetadata(md map[string]string) ([]byte, error) {
	if len(md) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(md)
}

func unmarshalMetadata(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var md map[string]string
	if err := json.Unmarshal(raw, &md); err != nil {
		return nil, err
	}
	return md, nil
}
