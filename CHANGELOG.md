# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `core`: Zero-dependency generic `Machine[S, E, C]`, `Builder` graph validator (reachability, final-state invariants, guard disambiguation, injective names), `Runner[S, E, C]` with optimistic locking (`WHERE version = ...`), immutable `fsm_transitions` audit log, `OnTransitionTx` / `AfterCommit` hooks, deterministic `Mermaid()` / `DOT()` export, `DBTX`/`WithTx` context helpers, and thread-safe `MemoryStore`.
- `migrations`: Embedded PostgreSQL and MySQL DDL (`PostgresFS`, `MySQLFS`).
- `store/postgres`: PostgreSQL `database/sql` store with `UPDATE ... RETURNING`, `WithSchema`, `WithTablePrefix`, `WithTxExtractor`, and `Migrate`.
- `store/mysql`: MySQL 8+ `database/sql` store with `INSERT IGNORE`, optimistic lock updates, `WithTablePrefix`, `WithTxExtractor`, and statement-split `Migrate`.
- `laravel`: Independent `github.com/vesforge/fsm/laravel` sub-module targeting `go.laravel.com v0.7.0` with `laravel.Package` registration, embedded `db.Migration`, `db.From(ctx)` transaction bridge, and `fsm:diagram` / `fsm:audit` CLI commands.
- `integration`: Real PostgreSQL 16 (`pgx/v5`) and MySQL 8.4 (`go-sql-driver/mysql`) integration test suite verifying initialization conflicts, transaction rollback/commit, 10-goroutine optimistic locking concurrency, transactional hooks, and audit ordering/filtering.
- Repository hygiene and CI gates: `.gitattributes`, `.editorconfig`, `.golangci.yml`, `CONTRIBUTING.md`, `SECURITY.md`, `golangci-lint`, `govulncheck`, weekly `go.laravel.com@latest` compatibility workflow, Postgres/MySQL service containers in CI, and Dependabot configuration.
