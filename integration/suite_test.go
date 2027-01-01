package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/vesforge/fsm/core"
	"github.com/vesforge/fsm/store/postgres"
)

type orderState string

const (
	statePending   orderState = "pending"
	statePaid      orderState = "paid"
	stateShipped   orderState = "shipped"
	stateDelivered orderState = "delivered"
)

type orderEvent string

const (
	eventPay     orderEvent = "pay"
	eventShip    orderEvent = "ship"
	eventDeliver orderEvent = "deliver"
)

type orderCtx struct {
	allow bool
}

func buildOrderMachine(t *testing.T) *core.Machine[orderState, orderEvent, orderCtx] {
	t.Helper()
	b := core.NewBuilder[orderState, orderEvent, orderCtx]().
		Initial(statePending).
		Transition(statePending, eventPay, statePaid, core.WithGuard("allowed", func(_ context.Context, tc core.TransitionContext[orderState, orderEvent, orderCtx]) (bool, error) {
			return tc.Data.allow, nil
		})).
		Transition(statePaid, eventShip, stateShipped).
		Transition(stateShipped, eventDeliver, stateDelivered).
		Final(stateDelivered)

	m, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return m
}

func runFSMIntegrationSuite(
	t *testing.T,
	db *sql.DB,
	store core.Store,
	reset func(t *testing.T),
) {
	t.Helper()
	ctx := context.Background()
	machine := buildOrderMachine(t)
	_, isPostgres := store.(*postgres.FSMStore)

	t.Run("InitAndDuplicateRejection", func(t *testing.T) {
		reset(t)
		runner, err := core.NewRunner(store, machine)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}

		inst, err := runner.Init(ctx, "order", "ord-1", core.WithInitialMetadata(map[string]string{"tenant": "acme"}))
		if err != nil {
			t.Fatalf("Init: %v", err)
		}
		if inst.Version != 1 || inst.State != statePending {
			t.Fatalf("unexpected initial instance: %+v", inst)
		}
		if inst.Metadata["tenant"] != "acme" {
			t.Fatalf("expected metadata tenant=acme, got %+v", inst.Metadata)
		}

		loaded, err := runner.Load(ctx, "order", "ord-1")
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if loaded.State != statePending || loaded.Version != 1 || loaded.Metadata["tenant"] != "acme" {
			t.Fatalf("unexpected loaded stateful instance: %+v", loaded)
		}

		_, err = runner.Init(ctx, "order", "ord-1")
		if !errors.Is(err, core.ErrEntityAlreadyExists) {
			t.Fatalf("expected ErrEntityAlreadyExists on duplicate Init, got %v", err)
		}

		// Distinct entity ID initializes cleanly at version 1.
		inst2, err := runner.Init(ctx, "order", "ord-2")
		if err != nil {
			t.Fatalf("Init ord-2: %v", err)
		}
		if inst2.Version != 1 {
			t.Fatalf("expected version 1 for ord-2, got %d", inst2.Version)
		}
	})

	t.Run("TxRollbackAndCommit", func(t *testing.T) {
		reset(t)
		runner, err := core.NewRunner(store, machine)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := runner.Init(ctx, "order", "ord-tx"); err != nil {
			t.Fatalf("Init: %v", err)
		}

		// Rolled-back outer transaction must discard both state update and audit record.
		tx1, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx rollback: %v", err)
		}
		tx1Ctx := core.WithTx(ctx, tx1)
		res1, err := runner.Fire(tx1Ctx, "order", "ord-tx", eventPay, orderCtx{allow: true}, core.WithActor("user-1"))
		if err != nil {
			_ = tx1.Rollback()
			t.Fatalf("Fire inside tx1: %v", err)
		}
		if res1.Instance.State != statePaid || res1.Instance.Version != 2 {
			_ = tx1.Rollback()
			t.Fatalf("unexpected res1: %+v", res1)
		}
		inTxLoaded, err := runner.Load(tx1Ctx, "order", "ord-tx")
		if err != nil || inTxLoaded.State != statePaid || inTxLoaded.Version != 2 {
			_ = tx1.Rollback()
			t.Fatalf("expected uncommitted paid@v2 inside tx1, got %+v err=%v", inTxLoaded, err)
		}
		if err := tx1.Rollback(); err != nil {
			t.Fatalf("Rollback tx1: %v", err)
		}

		afterRollback, err := runner.Load(ctx, "order", "ord-tx")
		if err != nil {
			t.Fatalf("Load after rollback: %v", err)
		}
		if afterRollback.State != statePending || afterRollback.Version != 1 {
			t.Fatalf("expected pending@v1 after rollback, got %+v", afterRollback)
		}
		auditAfterRollback, err := runner.Audit(ctx, "order", "ord-tx")
		if err != nil {
			t.Fatalf("Audit after rollback: %v", err)
		}
		if len(auditAfterRollback) != 0 {
			t.Fatalf("expected 0 audit rows after rollback, got %d", len(auditAfterRollback))
		}

		// Committed outer transaction must persist both state update and audit record.
		tx2, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx commit: %v", err)
		}
		tx2Ctx := core.WithTx(ctx, tx2)
		res2, err := runner.Fire(tx2Ctx, "order", "ord-tx", eventPay, orderCtx{allow: true},
			core.WithActor("user-2"),
			core.WithReason("payment captured"),
		)
		if err != nil {
			_ = tx2.Rollback()
			t.Fatalf("Fire inside tx2: %v", err)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("Commit tx2: %v", err)
		}

		afterCommit, err := runner.Load(ctx, "order", "ord-tx")
		if err != nil {
			t.Fatalf("Load after commit: %v", err)
		}
		if afterCommit.State != statePaid || afterCommit.Version != 2 {
			t.Fatalf("expected paid@v2 after commit, got %+v", afterCommit)
		}
		auditAfterCommit, err := runner.Audit(ctx, "order", "ord-tx")
		if err != nil {
			t.Fatalf("Audit after commit: %v", err)
		}
		if len(auditAfterCommit) != 1 || auditAfterCommit[0].ID != res2.Transition.ID || auditAfterCommit[0].Version != 2 {
			t.Fatalf("expected 1 committed audit row at v2, got %+v", auditAfterCommit)
		}
	})

	t.Run("OptimisticLockingConcurrency", func(t *testing.T) {
		reset(t)
		runner, err := core.NewRunner(store, machine)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := runner.Init(ctx, "order", "ord-race"); err != nil {
			t.Fatalf("Init: %v", err)
		}

		const workers = 10
		start := make(chan struct{})
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)

		for i := range workers {
			go func(idx int) {
				defer wg.Done()
				<-start
				_, errs[idx] = runner.Fire(
					ctx,
					"order",
					"ord-race",
					eventPay,
					orderCtx{allow: true},
					core.WithExpectedVersion(1),
					core.WithActor(fmt.Sprintf("worker-%d", idx)),
				)
			}(i)
		}

		close(start)
		wg.Wait()

		var successes, conflicts int
		for i, fireErr := range errs {
			if fireErr == nil {
				successes++
				continue
			}
			if errors.Is(fireErr, core.ErrVersionConflict) {
				conflicts++
				continue
			}
			t.Fatalf("worker %d returned unexpected error: %v", i, fireErr)
		}
		if successes != 1 || conflicts != workers-1 {
			t.Fatalf("expected 1 success and %d version conflicts, got successes=%d conflicts=%d", workers-1, successes, conflicts)
		}

		loaded, err := runner.Load(ctx, "order", "ord-race")
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if loaded.State != statePaid || loaded.Version != 2 {
			t.Fatalf("expected paid@v2, got %+v", loaded)
		}

		records, err := runner.Audit(ctx, "order", "ord-race")
		if err != nil {
			t.Fatalf("Audit: %v", err)
		}
		if len(records) != 1 || records[0].Version != 2 {
			t.Fatalf("expected exactly 1 audit record at version 2, got %+v", records)
		}
	})

	t.Run("TransactionalOutboxHook", func(t *testing.T) {
		reset(t)
		const sideEffectsTable = "fsm_side_effects"
		if _, err := db.ExecContext(ctx, fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (id VARCHAR(64) PRIMARY KEY, payload VARCHAR(255) NOT NULL)",
			sideEffectsTable,
		)); err != nil {
			t.Fatalf("create side effects table: %v", err)
		}
		if _, err := db.ExecContext(ctx, "DELETE FROM "+sideEffectsTable); err != nil {
			t.Fatalf("clear side effects table: %v", err)
		}
		t.Cleanup(func() {
			_, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+sideEffectsTable)
		})

		insertEffect := func(txCtx context.Context, id, payload string) error {
			tx, ok := core.TxFromContext(txCtx)
			if !ok {
				return errors.New("expected active tx in OnTransitionTx context")
			}
			var query string
			if isPostgres {
				query = fmt.Sprintf("INSERT INTO %s (id, payload) VALUES ($1, $2)", sideEffectsTable)
			} else {
				query = fmt.Sprintf("INSERT INTO %s (id, payload) VALUES (?, ?)", sideEffectsTable)
			}
			_, err := tx.ExecContext(txCtx, query, id, payload)
			return err
		}

		countEffects := func() int {
			var n int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+sideEffectsTable).Scan(&n); err != nil {
				t.Fatalf("count side effects: %v", err)
			}
			return n
		}

		setupRunner, err := core.NewRunner(store, machine)
		if err != nil {
			t.Fatalf("NewRunner setup: %v", err)
		}
		if _, err := setupRunner.Init(ctx, "order", "ord-hook"); err != nil {
			t.Fatalf("Init: %v", err)
		}

		// Case 1: OnTransitionTx error rolls back instance update, audit row, and side-effect insert.
		errHook := errors.New("outbox publish failed")
		var afterCommitCalls atomic.Int32
		failingRunner, err := core.NewRunner(
			store,
			machine,
			core.WithOnTransitionTx[orderState, orderEvent, orderCtx](func(txCtx context.Context, rec core.TransitionRecord, _ orderCtx) error {
				if err := insertEffect(txCtx, rec.ID, "should-rollback"); err != nil {
					return err
				}
				return errHook
			}),
			core.WithAfterCommit[orderState, orderEvent, orderCtx](func(_ context.Context, _ core.TransitionRecord, _ orderCtx) error {
				afterCommitCalls.Add(1)
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner failing: %v", err)
		}

		_, err = failingRunner.Fire(ctx, "order", "ord-hook", eventPay, orderCtx{allow: true})
		if !errors.Is(err, errHook) {
			t.Fatalf("expected errHook, got %v", err)
		}
		if got := afterCommitCalls.Load(); got != 0 {
			t.Fatalf("expected 0 AfterCommit calls on rollback, got %d", got)
		}
		loadedAfterFail, err := setupRunner.Load(ctx, "order", "ord-hook")
		if err != nil {
			t.Fatalf("Load after failing hook: %v", err)
		}
		if loadedAfterFail.State != statePending || loadedAfterFail.Version != 1 {
			t.Fatalf("expected pending@v1 after hook rollback, got %+v", loadedAfterFail)
		}
		auditAfterFail, err := setupRunner.Audit(ctx, "order", "ord-hook")
		if err != nil {
			t.Fatalf("Audit after failing hook: %v", err)
		}
		if len(auditAfterFail) != 0 {
			t.Fatalf("expected 0 audit rows after hook rollback, got %d", len(auditAfterFail))
		}
		if got := countEffects(); got != 0 {
			t.Fatalf("expected 0 side-effect rows after hook rollback, got %d", got)
		}

		// Case 2: Successful OnTransitionTx commits instance update, audit row, and side-effect row together.
		var committedRecID string
		successRunner, err := core.NewRunner(
			store,
			machine,
			core.WithOnTransitionTx[orderState, orderEvent, orderCtx](func(txCtx context.Context, rec core.TransitionRecord, _ orderCtx) error {
				return insertEffect(txCtx, rec.ID, rec.FromState+"->"+rec.ToState)
			}),
			core.WithAfterCommit[orderState, orderEvent, orderCtx](func(_ context.Context, rec core.TransitionRecord, _ orderCtx) error {
				afterCommitCalls.Add(1)
				committedRecID = rec.ID
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner success: %v", err)
		}

		res, err := successRunner.Fire(ctx, "order", "ord-hook", eventPay, orderCtx{allow: true})
		if err != nil {
			t.Fatalf("Fire success: %v", err)
		}
		if res.Instance.State != statePaid || res.Instance.Version != 2 {
			t.Fatalf("expected paid@v2, got %+v", res.Instance)
		}
		if got := afterCommitCalls.Load(); got != 1 || committedRecID != res.Transition.ID {
			t.Fatalf("expected 1 AfterCommit call for %s, got count=%d id=%s", res.Transition.ID, got, committedRecID)
		}
		auditAfterOK, err := setupRunner.Audit(ctx, "order", "ord-hook")
		if err != nil {
			t.Fatalf("Audit after success: %v", err)
		}
		if len(auditAfterOK) != 1 || auditAfterOK[0].ID != res.Transition.ID {
			t.Fatalf("expected 1 audit row after commit, got %+v", auditAfterOK)
		}
		if got := countEffects(); got != 1 {
			t.Fatalf("expected 1 committed side-effect row, got %d", got)
		}
	})

	t.Run("AuditOrderingAndFilters", func(t *testing.T) {
		reset(t)
		runner, err := core.NewRunner(store, machine)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := runner.Init(ctx, "order", "ord-audit"); err != nil {
			t.Fatalf("Init ord-audit: %v", err)
		}
		if _, err := runner.Init(ctx, "order", "ord-other"); err != nil {
			t.Fatalf("Init ord-other: %v", err)
		}

		// Guard rejection must write zero audit rows.
		_, err = runner.Fire(ctx, "order", "ord-audit", eventPay, orderCtx{allow: false})
		if !errors.Is(err, core.ErrGuardRejected) {
			t.Fatalf("expected ErrGuardRejected, got %v", err)
		}
		rejectedAudit, err := runner.Audit(ctx, "order", "ord-audit")
		if err != nil {
			t.Fatalf("Audit after rejection: %v", err)
		}
		if len(rejectedAudit) != 0 {
			t.Fatalf("expected 0 audit rows after guard rejection, got %d", len(rejectedAudit))
		}

		// Multi-step lifecycle: v2 (pay), v3 (ship), v4 (deliver).
		if _, err := runner.Fire(ctx, "order", "ord-audit", eventPay, orderCtx{allow: true},
			core.WithActor("cashier"),
			core.WithReason("paid"),
			core.WithTransitionMetadata(map[string]string{"step": "1"}),
		); err != nil {
			t.Fatalf("Fire pay: %v", err)
		}
		if _, err := runner.Fire(ctx, "order", "ord-audit", eventShip, orderCtx{},
			core.WithActor("warehouse"),
			core.WithReason("shipped"),
			core.WithTransitionMetadata(map[string]string{"step": "2"}),
		); err != nil {
			t.Fatalf("Fire ship: %v", err)
		}
		if _, err := runner.Fire(ctx, "order", "ord-audit", eventDeliver, orderCtx{},
			core.WithActor("courier"),
			core.WithReason("delivered"),
			core.WithTransitionMetadata(map[string]string{"step": "3"}),
		); err != nil {
			t.Fatalf("Fire deliver: %v", err)
		}

		// Unrelated entity transition to verify EntityID filtering.
		if _, err := runner.Fire(ctx, "order", "ord-other", eventPay, orderCtx{allow: true}); err != nil {
			t.Fatalf("Fire ord-other: %v", err)
		}

		asc, err := runner.Audit(ctx, "order", "ord-audit")
		if err != nil {
			t.Fatalf("Audit asc: %v", err)
		}
		if len(asc) != 3 {
			t.Fatalf("expected 3 ascending records, got %d", len(asc))
		}
		if asc[0].Version != 2 || asc[1].Version != 3 || asc[2].Version != 4 {
			t.Fatalf("unexpected ascending version order: %+v", asc)
		}
		if asc[0].Actor != "cashier" || asc[1].Metadata["step"] != "2" || asc[2].ToState != string(stateDelivered) {
			t.Fatalf("unexpected audit fields: %+v", asc)
		}

		desc, err := runner.Audit(ctx, "order", "ord-audit", core.WithAuditDescending(true))
		if err != nil {
			t.Fatalf("Audit desc: %v", err)
		}
		if len(desc) != 3 || desc[0].Version != 4 || desc[1].Version != 3 || desc[2].Version != 2 {
			t.Fatalf("unexpected descending order: %+v", desc)
		}

		afterV2, err := runner.Audit(ctx, "order", "ord-audit", core.WithAfterVersion(2))
		if err != nil {
			t.Fatalf("Audit afterVersion=2: %v", err)
		}
		if len(afterV2) != 2 || afterV2[0].Version != 3 || afterV2[1].Version != 4 {
			t.Fatalf("unexpected afterVersion=2 result: %+v", afterV2)
		}

		paged, err := runner.Audit(ctx, "order", "ord-audit",
			core.WithAuditLimit(1),
			core.WithAuditOffset(1),
		)
		if err != nil {
			t.Fatalf("Audit limit/offset: %v", err)
		}
		if len(paged) != 1 || paged[0].Version != 3 {
			t.Fatalf("expected single record at version 3, got %+v", paged)
		}

		pagedDesc, err := runner.Audit(ctx, "order", "ord-audit",
			core.WithAuditDescending(true),
			core.WithAuditLimit(2),
			core.WithAuditOffset(1),
		)
		if err != nil {
			t.Fatalf("Audit desc limit/offset: %v", err)
		}
		if len(pagedDesc) != 2 || pagedDesc[0].Version != 3 || pagedDesc[1].Version != 2 {
			t.Fatalf("expected versions [3, 2] for desc limit=2 offset=1, got %+v", pagedDesc)
		}
	})

	t.Run("case-sensitive entity IDs and microsecond timestamp round-trip", func(t *testing.T) {
		reset(t)
		m := buildOrderMachine(t)
		runner, err := core.NewRunner(store, m)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}

		stUpper, err := runner.Init(ctx, "order", "AbC-1")
		if err != nil {
			t.Fatalf("Init AbC-1: %v", err)
		}
		stLower, err := runner.Init(ctx, "order", "abc-1")
		if err != nil {
			t.Fatalf("Init abc-1 (must be distinct from AbC-1): %v", err)
		}
		loadedUpper, err := runner.Load(ctx, "order", "AbC-1")
		if err != nil {
			t.Fatalf("Load AbC-1: %v", err)
		}
		if !stUpper.UpdatedAt.Equal(loadedUpper.UpdatedAt) {
			t.Fatalf("timestamp round-trip mismatch: init=%v loaded=%v", stUpper.UpdatedAt, loadedUpper.UpdatedAt)
		}
		if stLower.EntityID != "abc-1" || loadedUpper.EntityID != "AbC-1" {
			t.Fatalf("case-sensitive ID collision: upper=%+v lower=%+v", loadedUpper, stLower)
		}
	})

	t.Run("external tx savepoint rolls back dirty write on txHook error", func(t *testing.T) {
		reset(t)
		m := buildOrderMachine(t)
		setupRunner, err := core.NewRunner(store, m)
		if err != nil {
			t.Fatalf("NewRunner setup: %v", err)
		}
		if _, err := setupRunner.Init(ctx, "order", "sp-1"); err != nil {
			t.Fatalf("Init sp-1: %v", err)
		}

		hookErr := errors.New("partial failure")
		failRunner, err := core.NewRunner(store, m,
			core.WithOnTransitionTx[orderState, orderEvent, orderCtx](func(context.Context, core.TransitionRecord, orderCtx) error {
				return hookErr
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner fail: %v", err)
		}

		extTx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if _, err := failRunner.Fire(core.WithTx(ctx, extTx), "order", "sp-1", eventPay, orderCtx{allow: true}); !errors.Is(err, hookErr) {
			_ = extTx.Rollback()
			t.Fatalf("expected hookErr, got %v", err)
		}
		// Outer tx commits cleanly; failed transition must have rolled back via SAVEPOINT.
		if err := extTx.Commit(); err != nil {
			t.Fatalf("extTx.Commit: %v", err)
		}

		loaded, err := setupRunner.Load(ctx, "order", "sp-1")
		if err != nil {
			t.Fatalf("Load sp-1: %v", err)
		}
		if loaded.State != statePending || loaded.Version != 1 {
			t.Fatalf("expected sp-1 rolled back to pending@1, got %s@%d", loaded.State, loaded.Version)
		}
		recs, err := setupRunner.Audit(ctx, "order", "sp-1")
		if err != nil {
			t.Fatalf("Audit sp-1: %v", err)
		}
		if len(recs) != 0 {
			t.Fatalf("expected 0 audit rows after savepoint rollback, got %+v", recs)
		}
	})

	t.Run("EntityIDOnlyAuditAndReentrantFire", func(t *testing.T) {
		reset(t)
		m := buildOrderMachine(t)
		var order []string
		var r *core.Runner[orderState, orderEvent, orderCtx]
		var err error
		r, err = core.NewRunner(store, m,
			core.WithOnTransitionTx[orderState, orderEvent, orderCtx](func(txCtx context.Context, rec core.TransitionRecord, _ orderCtx) error {
				if rec.EntityID == "re-1" && rec.ToState == string(statePaid) {
					_, fErr := r.Fire(txCtx, "order", "re-1", eventShip, orderCtx{})
					return fErr
				}
				return nil
			}),
			core.WithAfterCommit[orderState, orderEvent, orderCtx](func(_ context.Context, rec core.TransitionRecord, _ orderCtx) error {
				order = append(order, rec.ToState)
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := r.Init(ctx, "order", "re-1"); err != nil {
			t.Fatalf("Init re-1: %v", err)
		}
		if _, err := r.Init(ctx, "order", "other-1"); err != nil {
			t.Fatalf("Init other-1: %v", err)
		}
		if _, err := r.Fire(ctx, "order", "re-1", eventPay, orderCtx{allow: true}); err != nil {
			t.Fatalf("re-entrant Fire: %v", err)
		}
		if _, err := r.Fire(ctx, "order", "other-1", eventPay, orderCtx{allow: true}); err != nil {
			t.Fatalf("Fire other-1: %v", err)
		}
		if len(order) < 2 || order[0] != string(statePaid) || order[1] != string(stateShipped) {
			t.Fatalf("expected FIFO after-commit [paid shipped], got %v", order)
		}

		// EntityID-only audit query exercises idx_fsm_transitions_entity_id.
		byID, err := r.Audit(ctx, "", "re-1")
		if err != nil {
			t.Fatalf("Audit entity_id only: %v", err)
		}
		if len(byID) != 2 || byID[0].ToState != string(statePaid) || byID[1].ToState != string(stateShipped) {
			t.Fatalf("unexpected EntityID-only audit records: %+v", byID)
		}
	})
}
