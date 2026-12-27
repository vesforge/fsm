# Integrating `github.com/vesforge/fsm`

## Module Layout

- `github.com/vesforge/fsm/core` — pure Go generic `Machine[S, E, C]`, `Builder`, `Runner`, `Mermaid()`/`DOT()` diagram export, `DBTX`/`WithTx` transaction context helpers, and thread-safe `MemoryStore` (stdlib only).
- `github.com/vesforge/fsm/store/postgres` — PostgreSQL `database/sql` implementation (`UPDATE ... RETURNING`, `WithSchema`, `WithTablePrefix`, `WithTxExtractor`, `Migrate`).
- `github.com/vesforge/fsm/store/mysql` — MySQL 8+ `database/sql` implementation (plain `INSERT` with duplicate-key 1062 mapping, `WithTablePrefix`, `WithTxExtractor`, `Migrate`).
- `github.com/vesforge/fsm/migrations` — embedded SQL migrations (`PostgresFS`, `MySQLFS`).
- `github.com/vesforge/fsm/laravel` — thin adapter sub-module for `go.laravel.com v0.7.0` (`package fsm`).
- `github.com/vesforge/fsm/integration` — real PostgreSQL & MySQL integration test suite (`POSTGRES_DSN`, `MYSQL_DSN`).

## Integration Rules

1. **Always construct and validate `Machine[S, E, C]` once at startup** using `NewBuilder` + `Build()`. Machines are immutable and safe for concurrent reuse.
2. **Use `WithExpectedVersion` for HTTP/RPC handlers** so stale concurrent updates fail fast with `core.ErrVersionConflict`.
3. **Use `WithOnTransitionTx` for atomic side effects** (such as publishing outbox events inside the same DB transaction as the state update and `fsm_transitions` insert).
4. **Keep `Machine` callbacks deterministic and transactional-aware**: `Runner.Fire` evaluates guards before entering the transaction and runs `OnExit`/`Action`/`OnEnter` inside the transaction hook so errors roll back cleanly.
5. **Run migrations** from `migrations.PostgresFS` or `migrations.MySQLFS` before calling `Runner.Init`, `Runner.Load`, `Runner.Fire`, or `Runner.Audit`.

## Verification Commands

```bash
go vet ./...
go test -race -v ./...
```
