package fsm

import (
	"context"

	laravel "go.laravel.com"
	"go.laravel.com/db"

	"github.com/vesforge/fsm/core"
)

const migrationName = "2026_12_27_000001_create_vesforge_fsm_tables"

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

var _ laravel.Package = (*Package)(nil)

// Package integrates vesforge/fsm with a Laravel Go application.
type Package struct {
	cfg Config
}

// New creates a Laravel Go Package ready to register in laravel.Options.Packages.
func New(cfg Config) *Package {
	return &Package{cfg: cfg}
}

// Register wires embedded schema migrations and FSM CLI commands into app.
func (p *Package) Register(app *laravel.Registrar) error {
	cfg := p.cfg
	app.Migrations(db.Migration{
		Name:          migrationName,
		NoTransaction: true,
		Run: func(ctx context.Context) error {
			return migrateFromContext(ctx, cfg)
		},
	})
	app.Commands(
		&diagramCommand{cfg: cfg},
		&auditCommand{cfg: cfg},
	)
	return nil
}

// Store returns a dialect-matched core.Store using the database connection or
// active transaction carried by ctx.
func (p *Package) Store(ctx context.Context) (core.Store, error) {
	return StoreFromContext(ctx, p.cfg)
}

// NewRunner constructs a transactional core.Runner bound to the database
// connection or active transaction carried by ctx.
func NewRunner[S comparable, E comparable, C any](ctx context.Context, cfg Config, m *core.Machine[S, E, C], opts ...core.RunnerOption[S, E, C]) (*core.Runner[S, E, C], error) {
	st, err := StoreFromContext(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return core.NewRunner(st, m, opts...)
}
