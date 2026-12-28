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
			if _, err := s.db.ExecContext(ctx, stmt); err != nil {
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
	if ctx != nil {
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
		// Line comment: -- ... \n or # ... \n
		if (ch == '-' && i+1 < n && sqlText[i+1] == '-') || ch == '#' {
			start := i
			if ch == '-' {
				i += 2
			} else {
				i++
			}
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
			for i < n {
				if sqlText[i] == '*' && i+1 < n && sqlText[i+1] == '/' {
					i += 2
					break
				}
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}
		// Single-quoted string literal (handles '' and backslash escapes)
		if ch == '\'' {
			hasCode = true
			start := i
			i++
			for i < n {
				if sqlText[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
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
		// Double-quoted string literal / identifier (handles "" and backslash escapes)
		if ch == '"' {
			hasCode = true
			start := i
			i++
			for i < n {
				if sqlText[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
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
		// Backtick-quoted identifier (handles `` escapes)
		if ch == '`' {
			hasCode = true
			start := i
			i++
			for i < n {
				if sqlText[i] == '`' {
					i++
					if i < n && sqlText[i] == '`' {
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
