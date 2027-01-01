// Package postgres provides a PostgreSQL database/sql Store implementation.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"strings"
	"time"

	"github.com/vesforge/fsm/core"
	"github.com/vesforge/fsm/internal/sqlscan"
	"github.com/vesforge/fsm/migrations"
)

// ErrNilDB is returned when New receives a nil *sql.DB.
var ErrNilDB = errors.New("postgres: sql.DB is required")

// Option configures a PostgreSQL Store.
type Option func(*Store)

// WithSchema places FSM tables inside the given PostgreSQL schema.
func WithSchema(schema string) Option {
	return func(s *Store) {
		s.schema = schema
	}
}

// WithTablePrefix prepends a prefix to all table, index, and constraint names.
// A trailing underscore is added automatically when omitted.
func WithTablePrefix(prefix string) Option {
	return func(s *Store) {
		s.tablePrefix = prefix
	}
}

// WithTxExtractor overrides how active transactions are extracted from context.Context.
// By default, transactions attached via core.WithTx are used.
func WithTxExtractor(fn core.TxExtractor) Option {
	return func(s *Store) {
		if fn != nil {
			s.txExtractor = fn
		}
	}
}

// Store provides PostgreSQL-backed persistence for FSM instances and audit logs using database/sql.
type Store struct {
	db          *sql.DB
	schema      string
	tablePrefix string
	txExtractor core.TxExtractor
}

// New constructs a PostgreSQL Store.
func New(db *sql.DB, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	s := &Store{
		db: db,
	}
	s.txExtractor = func(ctx context.Context) core.DBTX {
		if tx, ok := core.TxFromContextForOwner(ctx, s.db); ok {
			return tx
		}
		return nil
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if err := core.ValidateSQLIdentifier(s.schema); err != nil {
		return nil, err
	}
	if err := core.ValidateTablePrefix(s.tablePrefix); err != nil {
		return nil, err
	}
	return s, nil
}

// FSM returns a core.Store backed by this PostgreSQL store.
func (s *Store) FSM() *FSMStore {
	return &FSMStore{store: s}
}

// Migrate executes the embedded PostgreSQL schema migrations statement-by-statement.
// A session-level advisory lock serializes concurrent Migrate calls for the same schema and prefix.
func (s *Store) Migrate(ctx context.Context) error {
	entries, err := fs.ReadDir(migrations.PostgresFS, "postgres")
	if err != nil {
		return fmt.Errorf("postgres: read embedded migrations: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		names = append(names, entry.Name())
	}
	return s.migrateFiles(ctx, names)
}

// MigrateFile executes a single embedded PostgreSQL schema migration file by name
// under the store's migration advisory lock.
func (s *Store) MigrateFile(ctx context.Context, name string) error {
	if !strings.HasSuffix(name, ".sql") || strings.ContainsAny(name, `/\`) {
		return fmt.Errorf("postgres: invalid migration file %q", name)
	}
	return s.migrateFiles(ctx, []string{name})
}

func (s *Store) migrateFiles(ctx context.Context, names []string) (retErr error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("postgres: acquire migration connection: %w", err)
	}
	defer func() { _ = conn.Close() }()

	lockKey := s.migrationLockKey()
	if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", lockKey); err != nil {
		return fmt.Errorf("postgres: acquire migration advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1)", lockKey); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("postgres: release migration advisory lock: %w", err))
		}
	}()

	if s.schema != "" {
		quotedSchema := quoteIdent(s.schema)
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", quotedSchema)); err != nil {
			return fmt.Errorf("postgres: create schema %s: %w", quotedSchema, err)
		}
	}

	for _, name := range names {
		raw, err := fs.ReadFile(migrations.PostgresFS, "postgres/"+name)
		if err != nil {
			return fmt.Errorf("postgres: read migration %s: %w", name, err)
		}
		sqlText := s.rewriteSQL(string(raw))
		for _, stmt := range splitStatements(sqlText) {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("postgres: apply migration %s: %w", name, err)
			}
		}
	}
	return nil
}

func (s *Store) migrationLockKey() int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("vesforge/fsm:" + s.schema + ":" + s.normalizedPrefix()))
	return int64(h.Sum64())
}

type ownedTxContextKey struct{}

type ownedTxContextValue struct {
	store *Store
	tx    core.DBTX
}

func (s *Store) withOwnedTx(ctx context.Context, tx core.DBTX) context.Context {
	return context.WithValue(ctx, ownedTxContextKey{}, ownedTxContextValue{store: s, tx: tx})
}

func (s *Store) txOrNil(ctx context.Context) core.DBTX {
	if s.txExtractor != nil {
		if tx := s.txExtractor(ctx); !core.IsNilDBTX(tx) {
			return tx
		}
	}
	if ctx != nil && !core.IsTxCleared(ctx) {
		if val, ok := ctx.Value(ownedTxContextKey{}).(ownedTxContextValue); ok && val.store == s && !core.IsNilDBTX(val.tx) {
			return val.tx
		}
	}
	return nil
}

func (s *Store) txOrDB(ctx context.Context) core.DBTX {
	if tx := s.txOrNil(ctx); tx != nil {
		return tx
	}
	return s.db
}

func (s *Store) normalizedPrefix() string {
	if s.tablePrefix == "" {
		return ""
	}
	if strings.HasSuffix(s.tablePrefix, "_") {
		return s.tablePrefix
	}
	return s.tablePrefix + "_"
}

func quoteIdent(id string) string {
	return `"` + id + `"`
}

func (s *Store) tableName(base string) string {
	name := quoteIdent(s.normalizedPrefix() + base)
	if s.schema != "" {
		return quoteIdent(s.schema) + "." + name
	}
	return name
}

func (s *Store) rewriteSQL(sqlText string) string {
	prefix := s.normalizedPrefix()
	replacer := strings.NewReplacer(
		"ON fsm_instances ", "ON "+s.tableName("fsm_instances")+" ",
		"ON fsm_transitions ", "ON "+s.tableName("fsm_transitions")+" ",
		"EXISTS fsm_instances ", "EXISTS "+s.tableName("fsm_instances")+" ",
		"EXISTS fsm_transitions ", "EXISTS "+s.tableName("fsm_transitions")+" ",
		"idx_fsm_instances_state", quoteIdent(prefix+"idx_fsm_instances_state"),
		"idx_fsm_transitions_entity_created", quoteIdent(prefix+"idx_fsm_transitions_entity_created"),
		"idx_fsm_transitions_entity_id", quoteIdent(prefix+"idx_fsm_transitions_entity_id"),
		"idx_fsm_transitions_created", quoteIdent(prefix+"idx_fsm_transitions_created"),
		"uq_fsm_transitions_entity_version", quoteIdent(prefix+"uq_fsm_transitions_entity_version"),
	)
	return sqlscan.Rewrite(sqlText, sqlscan.Postgres, replacer.Replace)
}

func splitStatements(sqlText string) []string {
	return sqlscan.Split(sqlText, sqlscan.Postgres)
}
