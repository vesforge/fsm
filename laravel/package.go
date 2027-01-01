package fsm

import (
	"context"
	"errors"
	"maps"

	laravel "go.laravel.com"
	"go.laravel.com/db"

	"github.com/vesforge/fsm/core"
)

const (
	migrationName              = "2026_12_27_000001_create_vesforge_fsm_tables"
	migrationNameEntityIDIndex = "2026_12_29_000002_add_vesforge_fsm_entity_id_index"
)

// DiagramExporter renders a finite state machine definition as Mermaid or Graphviz DOT.
type DiagramExporter interface {
	Mermaid() string
	DOT() string
}

// Config configures the Laravel Go FSM package adapter.
type Config struct {
	// Connection names a configured Laravel Go database connection.
	// Empty uses the application's default connection.
	Connection string

	// Schema optionally places tables inside a dedicated PostgreSQL schema.
	Schema string

	// TablePrefix optionally prefixes all FSM tables, indexes, and constraints.
	TablePrefix string

	// Machines registers named state machines for CLI diagram export via fsm:diagram.
	Machines map[string]DiagramExporter
}

func cloneConfig(cfg Config) Config {
	out := cfg
	if cfg.Machines != nil {
		out.Machines = maps.Clone(cfg.Machines)
	}
	return out
}

var _ laravel.Package = (*Package)(nil)

// Package integrates vesforge/fsm with a Laravel Go application.
type Package struct {
	cfg Config
}

// New creates a Laravel Go Package ready to register in laravel.Options.Packages.
// The Machines map in cfg is cloned so subsequent caller mutations cannot affect the package.
func New(cfg Config) *Package {
	return &Package{cfg: cloneConfig(cfg)}
}

// Config returns a copy of the package configuration with a cloned Machines map.
func (p *Package) Config() Config {
	if p == nil {
		return Config{}
	}
	return cloneConfig(p.cfg)
}

// Register validates SQL identifiers and wires embedded schema migrations and FSM CLI commands into app.
func (p *Package) Register(app *laravel.Registrar) error {
	if app == nil {
		return errors.New("fsm/laravel: registrar is required")
	}
	cfg := p.Config()
	if err := core.ValidateSQLIdentifier(cfg.Schema); err != nil {
		return err
	}
	if err := core.ValidateTablePrefix(cfg.TablePrefix); err != nil {
		return err
	}
	app.Migrations(
		db.Migration{
			Name:          migrationName,
			NoTransaction: true,
			Run: func(ctx context.Context) error {
				return migrateFileFromContext(ctx, cfg, "0001_init.sql")
			},
		},
		db.Migration{
			Name:          migrationNameEntityIDIndex,
			NoTransaction: true,
			Run: func(ctx context.Context) error {
				return migrateFileFromContext(ctx, cfg, "0002_entity_id_index.sql")
			},
		},
	)
	app.Commands(
		&diagramCommand{cfg: cfg},
		&auditCommand{cfg: cfg},
	)
	return nil
}

// Store returns a dialect-matched core.Store using the database connection or
// active transaction carried by ctx.
func (p *Package) Store(ctx context.Context) (core.Store, error) {
	return StoreFromContext(ctx, p.Config())
}

// NewRunner constructs a transactional core.Runner bound to the database
// connection or active transaction carried by ctx.
// It automatically prepends a pool-scoped after-commit scheduler backed by
// db.AfterCommit so AfterCommit hooks defer until the outermost Laravel Go
// transaction on the same connection commits, and return
// core.ErrAfterCommitInExternalTx when called inside a manual core.WithTx or
// an unrelated connection transaction.
func NewRunner[S comparable, E comparable, C any](ctx context.Context, cfg Config, m *core.Machine[S, E, C], opts ...core.RunnerOption[S, E, C]) (*core.Runner[S, E, C], error) {
	st, baseConn, err := storeAndConnFromContext(ctx, cfg)
	if err != nil {
		return nil, err
	}
	validate := func(callCtx context.Context) error {
		if core.IsManualTxContext(callCtx) {
			return core.ErrAfterCommitInExternalTx
		}
		callConn, err := safeResolveDB(callCtx, cfg.Connection)
		if err != nil || callConn == nil || !callConn.InTransaction() || callConn.Pool() != baseConn.Pool() {
			return core.ErrAfterCommitInExternalTx
		}
		return nil
	}
	scheduler := func(callCtx context.Context, run func(context.Context) error) error {
		if err := validate(callCtx); err != nil {
			return err
		}
		callConn, err := safeResolveDB(callCtx, cfg.Connection)
		if err != nil {
			return core.ErrAfterCommitInExternalTx
		}
		return db.AfterCommit(core.WithTx(callConn.Context(callCtx), nil), run)
	}
	allOpts := make([]core.RunnerOption[S, E, C], 0, len(opts)+2)
	allOpts = append(allOpts,
		core.WithAfterCommitScheduler[S, E, C](scheduler),
		core.WithAfterCommitValidator[S, E, C](validate),
	)
	allOpts = append(allOpts, opts...)
	return core.NewRunner(st, m, allOpts...)
}

// NewRunnerFromPackage constructs a transactional core.Runner using pkg's configuration.
func NewRunnerFromPackage[S comparable, E comparable, C any](ctx context.Context, pkg *Package, m *core.Machine[S, E, C], opts ...core.RunnerOption[S, E, C]) (*core.Runner[S, E, C], error) {
	if pkg == nil {
		return nil, errors.New("fsm/laravel: package is required")
	}
	return NewRunner(ctx, pkg.Config(), m, opts...)
}
