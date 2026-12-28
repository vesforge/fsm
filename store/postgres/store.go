// Package postgres provides a PostgreSQL database/sql Store implementation.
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
func (s *Store) Migrate(ctx context.Context) error {
	if s.schema != "" {
		quotedSchema := quoteIdent(s.schema)
		if _, err := s.db.ExecContext(ctx, fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", quotedSchema)); err != nil {
			return fmt.Errorf("postgres: create schema %s: %w", quotedSchema, err)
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
		sqlText := s.rewriteSQL(string(raw))
		for _, stmt := range splitStatements(sqlText) {
			if _, err := s.db.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("postgres: apply migration %s: %w", entry.Name(), err)
			}
		}
	}
	return nil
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
	if ctx != nil {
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
		"idx_fsm_transitions_created", quoteIdent(prefix+"idx_fsm_transitions_created"),
		"uq_fsm_transitions_entity_version", quoteIdent(prefix+"uq_fsm_transitions_entity_version"),
	)
	return replacer.Replace(sqlText)
}

func splitStatements(sqlText string) []string {
	var (
		stmts   []string
		buf     strings.Builder
		hasCode bool
	)
	flush := func() {
		if hasCode {
			if s := strings.TrimSpace(buf.String()); s != "" {
				stmts = append(stmts, s)
			}
		}
		buf.Reset()
		hasCode = false
	}

	n := len(sqlText)
	for i := 0; i < n; {
		ch := sqlText[i]
		// Line comment: -- ... \n
		if ch == '-' && i+1 < n && sqlText[i+1] == '-' {
			start := i
			i += 2
			for i < n && sqlText[i] != '\n' {
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}
		// Block comment: /* ... */
		if ch == '/' && i+1 < n && sqlText[i+1] == '*' {
			start := i
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if sqlText[i] == '/' && i+1 < n && sqlText[i+1] == '*' {
					depth++
					i += 2
					continue
				}
				if sqlText[i] == '*' && i+1 < n && sqlText[i+1] == '/' {
					depth--
					i += 2
					continue
				}
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}
		// Single-quoted string literal (handles '' escapes)
		if ch == '\'' {
			hasCode = true
			start := i
			i++
			for i < n {
				if sqlText[i] == '\'' {
					i++
					if i < n && sqlText[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}
		// Double-quoted identifier (handles "" escapes)
		if ch == '"' {
			hasCode = true
			start := i
			i++
			for i < n {
				if sqlText[i] == '"' {
					i++
					if i < n && sqlText[i] == '"' {
						i++
						continue
					}
					break
				}
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}
		// Dollar-quoted string: $tag$ ... $tag$
		if ch == '$' {
			if tag, ok := scanDollarTag(sqlText[i:]); ok {
				hasCode = true
				start := i
				i += len(tag)
				if end := strings.Index(sqlText[i:], tag); end >= 0 {
					i += end + len(tag)
				} else {
					i = n
				}
				buf.WriteString(sqlText[start:i])
				continue
			}
		}
		if ch == ';' {
			flush()
			i++
			continue
		}
		if ch != ' ' && ch != '\t' && ch != '\r' && ch != '\n' {
			hasCode = true
		}
		buf.WriteByte(ch)
		i++
	}
	flush()
	return stmts
}

func scanDollarTag(s string) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	for i := 1; i < len(s); i++ {
		ch := s[i]
		if ch == '$' {
			return s[:i+1], true
		}
		isAlpha := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 1 && !isAlpha {
			return "", false
		}
		if !isAlpha && !isDigit {
			return "", false
		}
	}
	return "", false
}
