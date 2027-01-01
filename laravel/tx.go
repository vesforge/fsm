package fsm

import (
	"context"
	"errors"
	"fmt"

	"go.laravel.com/db"

	"github.com/vesforge/fsm/core"
	"github.com/vesforge/fsm/store/mysql"
	"github.com/vesforge/fsm/store/postgres"
)

var (
	// ErrUnsupportedDialect is returned when the configured database dialect
	// is not supported by vesforge/fsm (supported: postgres, mysql, mariadb).
	ErrUnsupportedDialect = errors.New("fsm/laravel: unsupported database dialect")
	// ErrDatabaseUnavailable is returned when ctx does not carry a usable Laravel Go database connection.
	ErrDatabaseUnavailable = errors.New("fsm/laravel: database connection is unavailable in context")
	// ErrSchemaUnsupported is returned when Config.Schema is set for a MySQL or MariaDB connection.
	ErrSchemaUnsupported = errors.New("fsm/laravel: Config.Schema is only supported on postgres")
)

func resolveDB(ctx context.Context, connection string) *db.DB {
	if connection != "" {
		return db.From(db.Connection(ctx, connection))
	}
	return db.From(ctx)
}

func safeResolveDB(ctx context.Context, connection string) (conn *db.DB, err error) {
	defer func() {
		if r := recover(); r != nil {
			conn = nil
			err = fmt.Errorf("%w: %v", ErrDatabaseUnavailable, r)
		}
	}()
	conn = resolveDB(ctx, connection)
	if conn == nil || conn.Pool() == nil {
		return nil, ErrDatabaseUnavailable
	}
	return conn, nil
}

func isTransactionHandle(ctx context.Context, conn *db.DB) (isTx bool) {
	if conn == nil {
		return false
	}
	defer func() {
		if r := recover(); r != nil {
			isTx = false
		}
	}()
	if conn.InTransaction() {
		return true
	}
	return db.From(db.Outside(conn.Context(ctx))) != conn
}

// TxExtractor returns a core.TxExtractor that reads the active transaction from
// go.laravel.com/db contexts. When ctx carries no active transaction on the
// configured connection, it returns nil so the store falls back to its *sql.DB pool.
//
// When connection is empty, TxExtractor binds to whichever active transaction is
// carried by ctx. Callers mixing multiple database connections should use
// StoreFromContext, which binds extraction to the resolved connection pool.
func TxExtractor(connection string) core.TxExtractor {
	return func(ctx context.Context) core.DBTX {
		if core.IsManualTxContext(ctx) {
			if tx, ok := core.TxFromContext(ctx); ok {
				if laravelDB, isLaravelDB := tx.(*db.DB); isLaravelDB && !isTransactionHandle(ctx, laravelDB) {
					if pool := laravelDB.Pool(); pool != nil {
						return pool
					}
				}
				return tx
			}
		}
		conn, err := safeResolveDB(ctx, connection)
		if err != nil || conn == nil {
			return nil
		}
		if tx, ok := core.TxFromContextForOwner(ctx, conn.Pool()); ok {
			if _, isLaravelDB := tx.(*db.DB); !isLaravelDB {
				return tx
			}
		}
		if !isTransactionHandle(ctx, conn) {
			return nil
		}
		return conn
	}
}

func storeAndConnFromContext(ctx context.Context, cfg Config) (core.Store, *db.DB, error) {
	baseConn, err := safeResolveDB(ctx, cfg.Connection)
	if err != nil {
		return nil, nil, err
	}
	extractor := func(callCtx context.Context) core.DBTX {
		if core.IsManualTxContext(callCtx) {
			if tx, ok := core.TxFromContext(callCtx); ok {
				if laravelDB, isLaravelDB := tx.(*db.DB); isLaravelDB && !isTransactionHandle(callCtx, laravelDB) {
					if pool := laravelDB.Pool(); pool != nil {
						return pool
					}
					return baseConn.Pool()
				}
				return tx
			}
		}
		if tx, ok := core.TxFromContextForOwner(callCtx, baseConn.Pool()); ok {
			if _, isLaravelDB := tx.(*db.DB); !isLaravelDB {
				return tx
			}
		}
		callConn, err := safeResolveDB(callCtx, cfg.Connection)
		if err != nil || callConn == nil || !isTransactionHandle(callCtx, callConn) {
			return nil
		}
		if callConn.Pool() != baseConn.Pool() {
			return nil
		}
		return callConn
	}

	switch baseConn.Dialect() {
	case db.Postgres:
		opts := []postgres.Option{
			postgres.WithTxExtractor(extractor),
		}
		if cfg.Schema != "" {
			opts = append(opts, postgres.WithSchema(cfg.Schema))
		}
		if cfg.TablePrefix != "" {
			opts = append(opts, postgres.WithTablePrefix(cfg.TablePrefix))
		}
		st, err := postgres.New(baseConn.Pool(), opts...)
		if err != nil {
			return nil, nil, err
		}
		return st.FSM(), baseConn, nil

	case db.MySQL, db.MariaDB:
		if cfg.Schema != "" {
			return nil, nil, ErrSchemaUnsupported
		}
		opts := []mysql.Option{
			mysql.WithTxExtractor(extractor),
		}
		if cfg.TablePrefix != "" {
			opts = append(opts, mysql.WithTablePrefix(cfg.TablePrefix))
		}
		st, err := mysql.New(baseConn.Pool(), opts...)
		if err != nil {
			return nil, nil, err
		}
		return st.FSM(), baseConn, nil

	default:
		return nil, nil, fmt.Errorf("%w: %v", ErrUnsupportedDialect, baseConn.Dialect())
	}
}

// StoreFromContext builds a dialect-matched core.Store from the go.laravel.com/db
// connection in ctx. Its transaction extractor is bound to the resolved connection pool
// so transactions on other named connections never leak into it.
func StoreFromContext(ctx context.Context, cfg Config) (core.Store, error) {
	st, _, err := storeAndConnFromContext(ctx, cfg)
	return st, err
}

func migrateFromContext(ctx context.Context, cfg Config) error {
	return runMigrationFromContext(ctx, cfg, "")
}

func migrateFileFromContext(ctx context.Context, cfg Config, file string) error {
	return runMigrationFromContext(ctx, cfg, file)
}

func runMigrationFromContext(ctx context.Context, cfg Config, file string) error {
	conn, err := safeResolveDB(ctx, cfg.Connection)
	if err != nil {
		return err
	}
	switch conn.Dialect() {
	case db.Postgres:
		var opts []postgres.Option
		if cfg.Schema != "" {
			opts = append(opts, postgres.WithSchema(cfg.Schema))
		}
		if cfg.TablePrefix != "" {
			opts = append(opts, postgres.WithTablePrefix(cfg.TablePrefix))
		}
		st, err := postgres.New(conn.Pool(), opts...)
		if err != nil {
			return err
		}
		if file != "" {
			return st.MigrateFile(ctx, file)
		}
		return st.Migrate(ctx)

	case db.MySQL, db.MariaDB:
		if cfg.Schema != "" {
			return ErrSchemaUnsupported
		}
		var opts []mysql.Option
		if cfg.TablePrefix != "" {
			opts = append(opts, mysql.WithTablePrefix(cfg.TablePrefix))
		}
		st, err := mysql.New(conn.Pool(), opts...)
		if err != nil {
			return err
		}
		if file != "" {
			return st.MigrateFile(ctx, file)
		}
		return st.Migrate(ctx)

	default:
		return fmt.Errorf("%w: %v", ErrUnsupportedDialect, conn.Dialect())
	}
}
