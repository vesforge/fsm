package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/vesforge/fsm/core"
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
		txExtractor: func(ctx context.Context) core.DBTX {
			if tx, ok := core.TxFromContext(ctx); ok {
				return tx
			}
			return nil
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if err := core.ValidateSQLIdentifier(s.schema); err != nil {
		return nil, err
	}
	if err := core.ValidateSQLIdentifier(s.tablePrefix); err != nil {
		return nil, err
	}
	return s, nil
}

// FSM returns a core.Store backed by this PostgreSQL store.
func (s *Store) FSM() *FSMStore {
	return &FSMStore{store: s}
}

// Migrate executes the embedded PostgreSQL schema migrations.
func (s *Store) Migrate(ctx context.Context) error {
	if s.schema != "" {
		if _, err := s.db.ExecContext(ctx, fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", s.schema)); err != nil {
			return fmt.Errorf("postgres: create schema %s: %w", s.schema, err)
		}
	}

	entries, err := fs.ReadDir(migrations.PostgresFS, "postgres")
	if err != nil {
		return fmt.Errorf("postgres: read embedded migrations: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		raw, err := fs.ReadFile(migrations.PostgresFS, "postgres/"+entry.Name())
		if err != nil {
			return fmt.Errorf("postgres: read migration %s: %w", entry.Name(), err)
		}
		stmt := s.rewriteSQL(string(raw))
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("postgres: apply migration %s: %w", entry.Name(), err)
		}
	}
	return nil
}

func (s *Store) txOrNil(ctx context.Context) core.DBTX {
	if s.txExtractor != nil {
		if tx := s.txExtractor(ctx); tx != nil {
			return tx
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

func (s *Store) tableName(base string) string {
	name := s.normalizedPrefix() + base
	if s.schema != "" {
		return s.schema + "." + name
	}
	return name
}

func (s *Store) rewriteSQL(sqlText string) string {
	prefix := s.normalizedPrefix()
	if s.schema == "" && prefix == "" {
		return sqlText
	}

	replacer := strings.NewReplacer(
		"ON fsm_instances ", "ON "+s.tableName("fsm_instances")+" ",
		"ON fsm_transitions ", "ON "+s.tableName("fsm_transitions")+" ",
		"EXISTS fsm_instances ", "EXISTS "+s.tableName("fsm_instances")+" ",
		"EXISTS fsm_transitions ", "EXISTS "+s.tableName("fsm_transitions")+" ",
		"idx_fsm_instances_", prefix+"idx_fsm_instances_",
		"idx_fsm_transitions_", prefix+"idx_fsm_transitions_",
		"uq_fsm_transitions_", prefix+"uq_fsm_transitions_",
	)
	return replacer.Replace(sqlText)
}
