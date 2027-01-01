package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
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

// FSMStore implements core.Store for MySQL 8+ and MariaDB 10.6+.
// Configure the DSN with `?parseTime=true&loc=UTC`.
type FSMStore struct {
	store *Store
}

// InExternalTx reports whether ctx carries an active transaction for this store.
func (s *FSMStore) InExternalTx(ctx context.Context) bool {
	return s.store.txOrNil(ctx) != nil
}

// ActiveTx returns the active transaction bound to ctx for this store, or nil.
func (s *FSMStore) ActiveTx(ctx context.Context) core.DBTX {
	return s.store.txOrNil(ctx)
}

// Create persists a new entity instance, returning core.ErrEntityAlreadyExists on duplicate key (Error 1062).
// Uses a plain INSERT rather than INSERT IGNORE so strict length, NOT NULL, and JSON validation errors surface.
func (s *FSMStore) Create(ctx context.Context, inst core.Instance) error {
	metaJSON, err := marshalMetadata(inst.Metadata)
	if err != nil {
		return fmt.Errorf("mysql: marshal instance metadata: %w", err)
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (
			entity_type, entity_id, current_state, version, metadata, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)
	`, s.store.tableName("fsm_instances"))

	_, err = s.store.txOrDB(ctx).ExecContext(ctx, query,
		inst.EntityType,
		inst.EntityID,
		inst.CurrentState,
		inst.Version,
		metaJSON,
		inst.CreatedAt.UTC(),
		inst.UpdatedAt.UTC(),
	)
	if err != nil {
		if isDuplicateKeyError(err) {
			return fmt.Errorf("%w: %s/%s", core.ErrEntityAlreadyExists, inst.EntityType, inst.EntityID)
		}
		return fmt.Errorf("mysql: create fsm instance: %w", err)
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
func (s *FSMStore) Transition(ctx context.Context, req core.TransitionRequest, txHook core.TransitionHook) (_ core.TransitionResult, retErr error) {
	activeTx := s.store.txOrNil(ctx)
	var (
		dbtx       core.DBTX
		hookCtx    context.Context
		tx         *sql.Tx
		spName     string
		spReleased bool
	)
	if activeTx == nil {
		var err error
		tx, err = s.store.db.BeginTx(ctx, nil)
		if err != nil {
			return core.TransitionResult{}, fmt.Errorf("mysql: begin transition tx: %w", err)
		}
		defer func() { _ = tx.Rollback() }()
		dbtx = tx
		hookCtx = s.store.withOwnedTx(core.WithScopedTx(ctx, tx, s.store.db), tx)
	} else {
		dbtx = activeTx
		if core.IsManualTxContext(ctx) {
			hookCtx = ctx
		} else {
			hookCtx = core.WithScopedTx(ctx, activeTx, s.store.db)
		}
		if _, isRawDB := activeTx.(*sql.DB); isRawDB {
			return core.TransitionResult{}, core.ErrNonTransactionalDBTX
		}
		spName = fmt.Sprintf("vesforge_fsm_sp_%d", savepointSeq.Add(1))
		if _, err := dbtx.ExecContext(ctx, "SAVEPOINT "+spName); err != nil {
			return core.TransitionResult{}, fmt.Errorf("mysql: create savepoint: %w", err)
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
	instancesTable := s.store.tableName("fsm_instances")
	transitionsTable := s.store.tableName("fsm_transitions")

	var (
		res sql.Result
		err error
	)
	if req.UpdateInstanceMetadata {
		instMetaJSON, marshalErr := marshalMetadata(req.InstanceMetadata)
		if marshalErr != nil {
			return core.TransitionResult{}, fmt.Errorf("mysql: marshal instance metadata: %w", marshalErr)
		}
		updateQuery := fmt.Sprintf(`
			UPDATE %s
			SET current_state = ?, version = version + 1, updated_at = ?, metadata = ?
			WHERE entity_type = ? AND entity_id = ? AND version = ? AND current_state = ?
		`, instancesTable)
		res, err = dbtx.ExecContext(ctx, updateQuery,
			req.ToState,
			nowUTC,
			instMetaJSON,
			req.EntityType,
			req.EntityID,
			req.ExpectedVersion,
			req.FromState,
		)
	} else {
		updateQuery := fmt.Sprintf(`
			UPDATE %s
			SET current_state = ?, version = version + 1, updated_at = ?
			WHERE entity_type = ? AND entity_id = ? AND version = ? AND current_state = ?
		`, instancesTable)
		res, err = dbtx.ExecContext(ctx, updateQuery,
			req.ToState,
			nowUTC,
			req.EntityType,
			req.EntityID,
			req.ExpectedVersion,
			req.FromState,
		)
	}
	if err != nil {
		return core.TransitionResult{}, fmt.Errorf("mysql: update fsm instance: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return core.TransitionResult{}, fmt.Errorf("mysql: transition rows affected: %w", err)
	}
	if affected == 0 {
		var exists int
		existsQuery := fmt.Sprintf(`
			SELECT 1
			FROM %s
			WHERE entity_type = ? AND entity_id = ?
			LOCK IN SHARE MODE
		`, instancesTable)
		existsErr := dbtx.QueryRowContext(ctx, existsQuery, req.EntityType, req.EntityID).Scan(&exists)
		if errors.Is(existsErr, sql.ErrNoRows) {
			return core.TransitionResult{}, fmt.Errorf("%w: %s/%s", core.ErrEntityNotFound, req.EntityType, req.EntityID)
		}
		if existsErr != nil {
			return core.TransitionResult{}, fmt.Errorf("mysql: check fsm instance existence: %w", existsErr)
		}
		return core.TransitionResult{}, fmt.Errorf("%w: expected %d for %s/%s", core.ErrVersionConflict, req.ExpectedVersion, req.EntityType, req.EntityID)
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
		return core.TransitionResult{}, fmt.Errorf("mysql: reload fsm instance: %w", err)
	}

	instMetadata, err := unmarshalMetadata(instMetaRaw)
	if err != nil {
		return core.TransitionResult{}, fmt.Errorf("mysql: unmarshal instance metadata: %w", err)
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
		return core.TransitionResult{}, fmt.Errorf("mysql: marshal transition metadata: %w", err)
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
		return core.TransitionResult{}, fmt.Errorf("mysql: insert fsm transition: %w", err)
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
			return core.TransitionResult{}, fmt.Errorf("mysql: release savepoint: %w", err)
		}
		spReleased = true
	}

	if tx != nil {
		if err := tx.Commit(); err != nil {
			return core.TransitionResult{}, fmt.Errorf("mysql: commit transition tx: %w", err)
		}
	}

	return core.TransitionResult{
		Instance:  inst,
		Record:    rec,
		Committed: tx != nil,
	}, nil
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
	orderBy := fmt.Sprintf("created_at %s, id %s", orderDir, orderDir)
	if q.EntityType != "" && q.EntityID != "" {
		orderBy = fmt.Sprintf("version %s", orderDir)
	}

	limit := q.Limit
	if limit <= 0 {
		limit = DefaultAuditLimit
	} else if limit > core.MaxAuditLimit {
		limit = core.MaxAuditLimit
	}
	args = append(args, limit)

	offsetClause := ""
	if q.Offset > 0 {
		offsetClause = " OFFSET ?"
		args = append(args, min(q.Offset, core.MaxAuditOffset))
	}

	query := fmt.Sprintf(`
		SELECT id, entity_type, entity_id, from_state, event, to_state,
		       version, actor, reason, metadata, created_at
		FROM %s
		%s
		ORDER BY %s
		LIMIT ?%s
	`, s.store.tableName("fsm_transitions"), whereClause, orderBy, offsetClause)

	rows, err := s.store.txOrDB(ctx).QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("mysql: query fsm audit: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var records []core.TransitionRecord
	for rows.Next() {
		rec, scanErr := scanTransitionRecord(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("mysql: scan transition record: %w", scanErr)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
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

// isDuplicateKeyError detects MySQL/MariaDB duplicate-key error 1062 (SQLSTATE 23000)
// without importing a concrete database driver into the zero-dependency root module.
func isDuplicateKeyError(err error) bool {
	if err == nil {
		return false
	}
	if matched, decided := findStructuredMySQLError(err, 1062, "23000"); decided {
		return matched
	}
	return checkDuplicateKeyMessage(err)
}

func findStructuredMySQLError(err error, targetNum uint64, targetSQLState string) (matched bool, decided bool) {
	if err == nil {
		return false, false
	}
	rv := reflect.ValueOf(err)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false, false
		}
		rv = rv.Elem()
	}
	if rv.Kind() == reflect.Struct {
		if num := rv.FieldByName("Number"); num.IsValid() {
			switch num.Kind() {
			case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
				if num.Uint() != targetNum {
					return false, true
				}
				return matchesSQLState(rv.FieldByName("SQLState"), targetSQLState), true
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
				if num.Int() < 0 || uint64(num.Int()) != targetNum {
					return false, true
				}
				return matchesSQLState(rv.FieldByName("SQLState"), targetSQLState), true
			}
		}
	}
	if single := errors.Unwrap(err); single != nil {
		if m, d := findStructuredMySQLError(single, targetNum, targetSQLState); d {
			return m, true
		}
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, sub := range multi.Unwrap() {
			if m, d := findStructuredMySQLError(sub, targetNum, targetSQLState); d {
				if m {
					return true, true
				}
				decided = true
			}
		}
		if decided {
			return false, true
		}
	}
	return false, false
}

func checkDuplicateKeyMessage(err error) bool {
	if err == nil {
		return false
	}
	if rv := reflect.ValueOf(err); rv.Kind() == reflect.Pointer && rv.IsNil() {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, "Duplicate entry") && (strings.HasPrefix(msg, "Error 1062 (23000):") ||
		strings.HasPrefix(msg, "Error 1062:") ||
		strings.Contains(msg, ": Error 1062 (23000):")) {
		return true
	}
	if single := errors.Unwrap(err); single != nil && checkDuplicateKeyMessage(single) {
		return true
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, sub := range multi.Unwrap() {
			if checkDuplicateKeyMessage(sub) {
				return true
			}
		}
	}
	return false
}

func matchesSQLState(field reflect.Value, target string) bool {
	if !field.IsValid() {
		return true
	}
	switch field.Kind() {
	case reflect.String:
		s := field.String()
		return s == "" || s == target
	case reflect.Array:
		if field.Len() == 5 && field.Type().Elem().Kind() == reflect.Uint8 {
			var buf [5]byte
			allZero := true
			for i := 0; i < 5; i++ {
				b := byte(field.Index(i).Uint())
				buf[i] = b
				if b != 0 {
					allZero = false
				}
			}
			return allZero || string(buf[:]) == target
		}
	case reflect.Slice:
		if field.Type().Elem().Kind() == reflect.Uint8 {
			s := string(field.Bytes())
			return s == "" || s == target
		}
	}
	return false
}
