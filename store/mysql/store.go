// Package mysql provides a MySQL 8+ and MariaDB 10.6+ database/sql Store implementation.
// Configure the DSN with `?parseTime=true&loc=UTC`.
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/vesforge/fsm/core"
	"github.com/vesforge/fsm/internal/sqlscan"
	"github.com/vesforge/fsm/migrations"
)

// ErrNilDB is returned when New receives a nil *sql.DB.
var ErrNilDB = errors.New("mysql: sql.DB is required")

// Option configures a MySQL Store.
type Option func(*Store)

// WithTablePrefix prepends a prefix to all table names.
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

// Store provides MySQL 8+ and MariaDB 10.6+ persistence for finite state machines
// using database/sql.
//
// Configure the MySQL/MariaDB DSN with `?parseTime=true&loc=UTC` so DATETIME(6)
// columns scan into UTC time.Time values.
type Store struct {
	db          *sql.DB
	tablePrefix string
	txExtractor core.TxExtractor
}

// New constructs a MySQL Store.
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
	if err := core.ValidateTablePrefix(s.tablePrefix); err != nil {
		return nil, err
	}
	return s, nil
}

// FSM returns a core.Store backed by this MySQL store.
func (s *Store) FSM() *FSMStore {
	return &FSMStore{store: s}
}

// Migrate executes the embedded MySQL schema migrations statement-by-statement.
func (s *Store) Migrate(ctx context.Context) error {
	entries, err := fs.ReadDir(migrations.MySQLFS, "mysql")
	if err != nil {
		return fmt.Errorf("mysql: read embedded migrations: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		raw, err := fs.ReadFile(migrations.MySQLFS, "mysql/"+entry.Name())
		if err != nil {
			return fmt.Errorf("mysql: read migration %s: %w", entry.Name(), err)
		}
		sqlText := s.rewriteSQL(string(raw))
		for _, stmt := range splitStatements(sqlText) {
			if _, err := s.db.ExecContext(ctx, stmt); err != nil && !isDuplicateIndexNameError(stmt, err) {
				return fmt.Errorf("mysql: apply migration %s: %w", entry.Name(), err)
			}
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
	return "`" + id + "`"
}

func (s *Store) tableName(base string) string {
	return quoteIdent(s.normalizedPrefix() + base)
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
	return sqlscan.Rewrite(sqlText, sqlscan.MySQL, replacer.Replace)
}

func splitStatements(sqlText string) []string {
	return sqlscan.Split(sqlText, sqlscan.MySQL)
}

// isDuplicateIndexNameError reports whether a CREATE INDEX statement failed because the index already exists (Error 1061).
// MySQL has no CREATE INDEX IF NOT EXISTS, so re-running Migrate tolerates this error.
func isDuplicateIndexNameError(stmt string, err error) bool {
	if err == nil || !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(stmt)), "CREATE INDEX") {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Error 1061") || strings.Contains(msg, "Duplicate key name")
}
