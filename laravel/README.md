# `github.com/vesforge/fsm/laravel`

Thin [Laravel Go](https://go.laravel.com) (`v0.7.0+`) adapter sub-module for `github.com/vesforge/fsm`. Lives in its own `go.mod` so plain Go services never pull `go.laravel.com` dependencies, and pre-1.0 framework updates only require releasing a new `laravel/v*` tag.

> **Compatibility:** Tested against `go.laravel.com v0.7.0` (Go `1.27`).

## Installation

```bash
go get github.com/vesforge/fsm/laravel
```

## Registration (`bootstrap/app.go`)

```go
package bootstrap

import (
	laravel "go.laravel.com"
	fsm "github.com/vesforge/fsm/laravel"
)

var FSM = fsm.New(fsm.Config{
	Schema:      "",           // Optional PostgreSQL schema
	TablePrefix: "",           // Optional table prefix
	Machines: map[string]fsm.DiagramExporter{
		"order": OrderMachine,
	},
})

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			FSM,
		},
	}
}
```

## Usage

### 1. Run Migrations & CLI Commands

`Register` automatically adds the embedded schema migration (`2026_12_27_000001_create_vesforge_fsm_tables`) and two CLI commands:

```bash
go run . migrate
go run . fsm:diagram -machine order -format mermaid
go run . fsm:diagram -machine order -format dot
go run . fsm:audit -type order -id ord-123 -limit 50 -desc
```

### 2. Transactional State Transitions

`NewRunner` and `NewRunnerFromPackage` automatically configure `core.WithAfterCommitScheduler(db.AfterCommit)` so `core.WithAfterCommit` hooks wait until the outermost `db.Transaction` commits and are discarded on rollback.

Inside `core.WithOnTransitionTx`, use `core.TxFromContext(txCtx)` to execute queries on the active transaction directly (do **not** open a nested `db.Transaction` when using a standalone `*sql.DB` store; when participating in an outer `db.Transaction`, `txCtx` carries the same active transaction).

```go
err := db.Transaction(r.Context(), func(ctx context.Context) error {
	runner, err := fsm.NewRunnerFromPackage(ctx, bootstrap.FSM, OrderMachine,
		core.WithOnTransitionTx[OrderState, OrderEvent, OrderData](func(txCtx context.Context, rec core.TransitionRecord, data OrderData) error {
			tx, ok := core.TxFromContext(txCtx)
			if !ok {
				return errors.New("expected active transaction")
			}
			_ = tx // Execute atomic side effects (e.g., outbox insert) on tx.
			return nil
		}),
		core.WithAfterCommit[OrderState, OrderEvent, OrderData](func(postCtx context.Context, rec core.TransitionRecord, data OrderData) error {
			// Deferred via db.AfterCommit until the outer transaction commits.
			return nil
		}),
	)
	if err != nil {
		return err
	}

	_, err = runner.Fire(ctx, "order", orderID, EventPay, orderData,
		core.WithActor("customer:42"),
		core.WithReason("checkout completed"),
	)
	return err
})
```

You can also pass `bootstrap.FSM.Config()` directly to `fsm.NewRunner(ctx, bootstrap.FSM.Config(), OrderMachine, ...)`.

### 3. Direct Store Resolution

```go
store, err := bootstrap.FSM.Store(ctx)
```
