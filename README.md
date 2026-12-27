# vesforge/fsm

Deterministic, type-safe **Finite State Machine** engine with transactional persistence, optimistic locking, immutable transition audit logs, and diagram export for Go and Laravel Go services.

- **Zero external dependencies** in the core module (`github.com/vesforge/fsm`) — standard library only.
- **Generic stateless `Machine[S, E, C]`**: Compile-time typed states, events, and transition contexts with graph validation (reachability, final states, guard ambiguity, injective names).
- **Transactional `Runner[S, E, C]`**: Atomic state transitions with `WHERE version = ...` optimistic locking, immutable `fsm_transitions` audit log, and `OnTransitionTx` / `AfterCommit` hooks.
- **Diagram export**: Deterministic Mermaid (`stateDiagram-v2`) and Graphviz DOT output.
- **Embedded SQL migrations**: PostgreSQL and MySQL DDL via `migrations.PostgresFS` and `migrations.MySQLFS`.

## Packages

| Package | Description |
| --- | --- |
| `core` | Generic `Builder`, `Machine`, `Runner`, `Mermaid()`/`DOT()` export, `DBTX`/`WithTx`, `Store` interface, and `MemoryStore` |
| `store/postgres` | PostgreSQL `database/sql` store (`UPDATE ... RETURNING`, schema/prefix options, `Migrate`) |
| `store/mysql` | MySQL 8+ and MariaDB 10.6+ `database/sql` store (plain `INSERT` + Error 1062 duplicate check, optimistic lock update, prefix option, `Migrate`) |
| `migrations` | Embedded PostgreSQL and MySQL DDL (`//go:embed`) |
| `laravel` | Thin `go.laravel.com v0.7.0` adapter sub-module (`laravel.Package`, `fsm:diagram`, `fsm:audit`) |
| `integration` | Real PostgreSQL 16 (`pgx/v5`) & MySQL 8.4 (`go-sql-driver/mysql`) integration test suite |

## Quick Start

```bash
go get github.com/vesforge/fsm
```

```go
machine, err := core.NewBuilder[string, string, OrderData]().
	Initial("pending").
	Final("completed").
	Transition("pending", "pay", "paid",
		core.WithGuard("positive_total", func(_ context.Context, tc core.TransitionContext[string, string, OrderData]) (bool, error) {
			return tc.Data.Amount > 0, nil
		}),
	).
	Transition("paid", "ship", "completed").
	Build()

pgStore, err := postgres.New(sqlDB, postgres.WithSchema("orders"))
err = pgStore.Migrate(ctx)

runner, err := core.NewRunner(pgStore.FSM(), machine,
	core.WithOnTransitionTx[string, string, OrderData](func(txCtx context.Context, rec core.TransitionRecord, data OrderData) error {
		// Runs inside the same DB transaction as the state update and audit insert.
		return nil
	}),
)

_, err = runner.Init(ctx, "order", "ord-1001")
res, err := runner.Fire(ctx, "order", "ord-1001", "pay", OrderData{Amount: 500},
	core.WithExpectedVersion(1),
	core.WithActor("billing-service"),
)
```

For MySQL 8+ or MariaDB 10.6+, swap in `mysql.New(sqlDB, mysql.WithTablePrefix("orders"))`. Always configure the MySQL/MariaDB DSN with `?parseTime=true&loc=UTC` so `DATETIME(6)` columns scan into UTC `time.Time` values.

> **Note:** `Runner.Init` persists the initial state without invoking `OnEnter` hooks. When multiple guarded transitions share `(from, event)`, they are evaluated in registration order and the first matching transition wins. Non-final sink states (states with no outgoing transitions) are permitted.

## Roadmap

- **v0.1.0 (Pre-release)**: Generic `Machine[S, E, C]`, `Builder` validation, transactional `Runner` with optimistic locking, immutable `fsm_transitions` audit log, Mermaid/DOT diagram export, `store/postgres` & `store/mysql` (MySQL 8+ / MariaDB 10.6+), embedded migrations, `laravel/` sub-module (`go.laravel.com v0.7.0`), and real Postgres 16 & MySQL 8.4 CI integration suite.

## License

MIT — see [LICENSE](LICENSE).
