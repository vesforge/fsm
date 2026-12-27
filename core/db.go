// Package core implements a zero-dependency generic finite state machine engine,
// transactional runner, diagram exporter, and in-memory test store.
package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
)

const (
	// MaxSQLIdentifierLength is the maximum byte length for SQL schema identifiers.
	MaxSQLIdentifierLength = 63
	// MaxTablePrefixLength is the maximum byte length for SQL table prefixes so prefixed index names fit within 63 bytes.
	MaxTablePrefixLength = 20
)

// ErrInvalidIdentifier is returned when a SQL schema or table prefix contains unsafe characters or exceeds length limits.
var ErrInvalidIdentifier = errors.New("fsm: invalid SQL identifier")

// DBTX abstracts query execution across *sql.DB and *sql.Tx.
type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// TxExtractor retrieves an active transaction from ctx, returning nil when none is present.
type TxExtractor func(ctx context.Context) DBTX

type txContextKey struct{}

func isNilDBTX(tx DBTX) bool {
	if tx == nil {
		return true
	}
	rv := reflect.ValueOf(tx)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// WithTx attaches an active database transaction to ctx.
// Passing nil or a typed-nil DBTX clears any transaction previously attached to ctx.
func WithTx(ctx context.Context, tx DBTX) context.Context {
	if isNilDBTX(tx) {
		return context.WithValue(ctx, txContextKey{}, nil)
	}
	return context.WithValue(ctx, txContextKey{}, tx)
}

// TxFromContext retrieves a non-nil transaction attached via WithTx.
func TxFromContext(ctx context.Context) (DBTX, bool) {
	if ctx == nil {
		return nil, false
	}
	tx, ok := ctx.Value(txContextKey{}).(DBTX)
	if !ok || isNilDBTX(tx) {
		return nil, false
	}
	return tx, true
}

// ValidateSQLIdentifier checks that name is empty or matches [a-zA-Z_][a-zA-Z0-9_]*
// and does not exceed MaxSQLIdentifierLength bytes.
func ValidateSQLIdentifier(name string) error {
	if name == "" {
		return nil
	}
	if len(name) > MaxSQLIdentifierLength {
		return fmt.Errorf("%w: %q exceeds %d bytes", ErrInvalidIdentifier, name, MaxSQLIdentifierLength)
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		isLetter := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isLetter {
			return fmt.Errorf("%w: %q", ErrInvalidIdentifier, name)
		}
		if !isLetter && !isDigit {
			return fmt.Errorf("%w: %q", ErrInvalidIdentifier, name)
		}
	}
	return nil
}

// ValidateTablePrefix checks that prefix is empty or a valid SQL identifier
// of at most MaxTablePrefixLength bytes.
func ValidateTablePrefix(prefix string) error {
	if err := ValidateSQLIdentifier(prefix); err != nil {
		return err
	}
	if len(prefix) > MaxTablePrefixLength {
		return fmt.Errorf("%w: table prefix %q exceeds %d bytes", ErrInvalidIdentifier, prefix, MaxTablePrefixLength)
	}
	return nil
}
