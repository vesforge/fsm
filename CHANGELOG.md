# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2027-01-01

### Added
- `store/postgres`, `store/mysql`, `laravel`: Added `MigrateFile` and `FSMStore.ActiveTx`, serialized MySQL `Migrate` with `GET_LOCK`/`RELEASE_LOCK` on a pinned connection, and registered incremental Laravel migrations for `0001_init.sql` and `0002_entity_id_index.sql`.
- `migrations`, `store/postgres`, `store/mysql`: Added `0002_entity_id_index.sql` (`idx_fsm_transitions_entity_id`) for `EntityID`-only audit queries, shared `internal/sqlscan` SQL tokenizer/rewriter, and PostgreSQL `pg_advisory_lock` guarding concurrent `Migrate`.
- `core`: Exported `ExternalTxDetector`, `ErrNonTransactionalDBTX`, `IsTxCleared`, and `MaxAuditOffset = 100000`.
- `laravel`: Added `-offset` and `-after-version` flags to `fsm:audit`, `ErrSchemaUnsupported` for MySQL/MariaDB schema configs, and cell sanitization in audit table output.
- `core`: Zero-dependency generic `Machine[S, E, C]`, `Builder` graph validator (reachability, final-state invariants, guard disambiguation, injective names), `Runner[S, E, C]` with optimistic locking (`WHERE version = ...`), immutable `fsm_transitions` audit log, `OnTransitionTx` / `AfterCommit` hooks with `WithAfterCommitScheduler`, `TransitionResult` / `TransitionHook` / `ErrAfterCommit` / `ErrAfterCommitInExternalTx`, `DefaultAuditLimit`, `MaxSQLIdentifierLength` / `MaxTablePrefixLength` / `ValidateTablePrefix`, deterministic `Mermaid()` / `DOT()` export, `DBTX`/`WithTx` context helpers, and thread-safe `MemoryStore`.
- `migrations`: Embedded PostgreSQL and MySQL DDL (`PostgresFS`, `MySQLFS`) with `(entity_type, created_at, id)` and `(created_at, id)` transition audit indexes.
- `store/postgres`: PostgreSQL `database/sql` store with quoted identifiers, comment/string/dollar-quote-aware statement splitting in `Migrate`, `UPDATE ... RETURNING` with `current_state` check, `WithSchema`, `WithTablePrefix`, `WithTxExtractor`, and `DefaultAuditLimit`.
- `store/mysql`: MySQL 8+ and MariaDB 10.6+ `database/sql` store with quoted identifiers, plain `INSERT` + duplicate-key error 1062 detection (preserving strict length/JSON validation), optimistic lock updates with `current_state` check, `WithTablePrefix`, `WithTxExtractor`, `DefaultAuditLimit`, and comment/string-literal-aware statement-split `Migrate`.
- `laravel`: Independent `github.com/vesforge/fsm/laravel` sub-module targeting `go.laravel.com v0.7.0` with `laravel.Package` registration, cloned `Config()`, `NewRunnerFromPackage`, automatic `db.AfterCommit` scheduling, safe `ErrDatabaseUnavailable` handling, pool-scoped transaction extraction (`Within`), embedded `db.Migration`, and `fsm:diagram` / `fsm:audit` CLI commands.
- `integration`: Real PostgreSQL 16 (`pgx/v5`) and MySQL 8.4 (`go-sql-driver/mysql`) integration test suite verifying initialization conflicts, transaction rollback/commit, 10-goroutine optimistic locking concurrency, transactional hooks, and audit ordering/filtering.
- Repository hygiene and CI gates: `.gitattributes`, `.editorconfig`, `.golangci.yml`, `CONTRIBUTING.md`, `SECURITY.md`, `golangci-lint`, `govulncheck`, weekly `go.laravel.com@latest` compatibility workflow, Postgres/MySQL service containers in CI, and Dependabot configuration.

### Changed
- `core`, `store/mysql`, `laravel`: Scoped re-entrant `Runner.Fire` `AfterCommit` queues to the active store/transaction identity, ensured panic cleanup via `defer`, propagated root `afterCommitValidator` to nested `Fire` calls, fixed `MemoryStore` closed-overlay panic and `IsTxCleared` parity, stripped all C0/C1/DEL control characters in `Mermaid()`/`DOT()`, fixed comment-prefixed `CREATE INDEX` Error 1061 tolerance in MySQL `Migrate`, guarded non-transactional `*db.DB` in `WithTx` and `Register(nil)`, and clamped `-offset` in `fsm:audit`.
- `core`: Supported re-entrant `Runner.Fire` inside `OnTransitionTx`/`OnEnter`/`Action` with FIFO root `AfterCommit` hook flushing; returned the applied `FireResult` wrapped in `ErrAfterCommit` when an external scheduler fails; cleared store-owned transactions on `WithTx(ctx, nil)` / `WithScopedTx(ctx, nil, ...)`; hardened `MemoryStore` commit window, lock cancellation, and `nil` context safety; escaped `&` (`&amp;&amp;`), control characters, U+2028/U+2029, and additional reserved keywords in `Mermaid()`.
- `store/postgres`, `store/mysql`: Joined savepoint rollback errors into returned errors and hardened duplicate-key detection.
- `core`: Renamed stateless `Machine.Fire` return type from `TransitionResult[S, E]` to `StepResult[S, E]` so `core.TransitionResult` represents the `Store.Transition` outcome (`Instance`, `Record`, `Committed`).
- `core`: `Runner.Init` now returns `(Stateful[S], error)` to match `Load` and `Fire`.
- `core`: `WithTx` and `TxFromContext` now reject typed-nil `DBTX` interfaces; `ValidateSQLIdentifier` enforces max 63 bytes and `ValidateTablePrefix` enforces max 20 bytes; `generateMonotonicID` clamps negative timestamps and adds a mutex-guarded sub-millisecond counter.
- `core`: `MemoryStore` uses synchronized per-transaction overlays with root-only LIFO entity lock release, full-map rollback snapshots, staged `Create` isolation, and `InExternalTx` awareness of active overlays and manual `WithTx` contexts (ignoring foreign `WithScopedTx` entries).
- `core`: Added `MaxAuditLimit = 1000` (enforced across all stores and `fsm:audit`), `IsNilDBTX`, `WithScopedTx`, `TxFromContextForOwner` (with explicit `scoped` flag and comparable-owner guard), `IsManualTxContext`, `WithAfterCommitValidator` (cleared when overriding `WithAfterCommitScheduler`), per-`Runner` monotonic ID generator, and microsecond timestamp truncation.
- `migrations`, `store/postgres`, `store/mysql`: Switched MySQL tables to `COLLATE=utf8mb4_bin` for case-sensitive parity with PostgreSQL; bound JSON metadata as `string` in both PostgreSQL (`::jsonb`) and MySQL (`interpolateParams=true`); tightened MySQL duplicate-key 1062 detection via structured error number inspection.
- `laravel`: Scoped transaction extraction to the resolved connection pool while honoring manual `core.WithTx(ctx, *db.DB)` calls, stripped `core.txContextKey` before `db.AfterCommit`, and ordered `WithAfterCommitScheduler` before `WithAfterCommitValidator` so caller overrides take effect cleanly.
- CI: Migrated `.golangci.yml` to v2 schema, upgraded CI to `golangci-lint-action@v9` (`v2.13.2`), pinned GitHub Actions SHAs and `govulncheck@v1.11.0`, added MariaDB 10.6 integration testing, added `-count=1` to `-race` test steps, added `govulncheck` to `test-integration`, and updated Postgres/MySQL healthchecks.
- `core`: `Mermaid()` rejects/aliases reserved keywords, uses `s_state` fallback, and escapes `;`, `%%`, `"`, `:`, `-->`, `<`, `>` in aliases and labels; `DOT()` avoids `__start` state name collisions.
- `store/postgres`, `store/mysql`, `core`: Aligned `Audit` ordering (`version` when both `EntityType` and `EntityID` are set, `created_at, id` when `EntityID` is empty) and `DefaultAuditLimit = 100`.
- `laravel`, `integration`: Updated `golang.org/x/net` and `golang.org/x/crypto` dependencies for security fixes.
