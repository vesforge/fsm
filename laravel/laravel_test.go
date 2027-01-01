package fsm

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"flag"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/db"

	"github.com/vesforge/fsm/core"
)

func TestInterfaceCompliance(t *testing.T) {
	var _ laravel.Package = New(Config{})
	var _ laravel.Command = (*diagramCommand)(nil)
	var _ laravel.Command = (*auditCommand)(nil)
	var _ DiagramExporter = buildTestMachine(t)
}

func buildTestMachine(t *testing.T) *core.Machine[string, string, struct{}] {
	t.Helper()
	b := core.NewBuilder[string, string, struct{}]().
		Initial("pending").
		State("paid").
		Final("shipped").
		Transition("pending", "pay", "paid").
		Transition("paid", "ship", "shipped")
	m, err := b.Build()
	if err != nil {
		t.Fatalf("build machine: %v", err)
	}
	return m
}

func runCommandWithFlags(t *testing.T, cmd laravel.Command, args ...string) (string, string, error) {
	t.Helper()
	if fp, ok := cmd.(interface{ Flags(*flag.FlagSet) }); ok {
		fs := flag.NewFlagSet(cmd.Name(), flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		fp.Flags(fs)
		if err := fs.Parse(args); err != nil {
			return "", "", err
		}
	}
	var stdout, stderr bytes.Buffer
	c := console.New(nil, &stdout, &stderr)
	err := cmd.Run(context.Background(), c)
	return stdout.String(), stderr.String(), err
}

func TestRegisterAndAppCommands(t *testing.T) {
	m := buildTestMachine(t)
	pkg := New(Config{
		Machines: map[string]DiagramExporter{
			"order": m,
		},
	})

	app, err := laravel.New(laravel.Options{
		Env:      config.NewEnv(nil),
		Packages: []laravel.Package{pkg},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer func() { _ = app.Close() }()

	var stdout, stderr bytes.Buffer
	c := console.New(nil, &stdout, &stderr)
	if err := app.Call(app.Context(context.Background()), c, "fsm:diagram"); err != nil {
		t.Fatalf("app.Call fsm:diagram: %v", err)
	}
	if !strings.Contains(stdout.String(), "stateDiagram-v2") || !strings.Contains(stdout.String(), "pending --> paid : pay") {
		t.Fatalf("unexpected diagram output: %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if err := app.Call(app.Context(context.Background()), c, "fsm:diagram", "-format", "dot"); err != nil {
		t.Fatalf("app.Call fsm:diagram -format dot: %v", err)
	}
	if !strings.Contains(stdout.String(), "digraph fsm") || !strings.Contains(stdout.String(), `"pending" -> "paid"`) {
		t.Fatalf("unexpected dot output: %q", stdout.String())
	}

	// Verify fsm:audit and migration are registered via Register using a fake DB driver.
	pgDrv := &fakeLaravelDriver{scheme: "testpg", dialect: db.Postgres}
	appWithDB, err := laravel.New(laravel.Options{
		Env:      config.NewEnv(nil),
		Drivers:  []db.Driver{pgDrv},
		Packages: []laravel.Package{pkg},
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.Database.URL = "testpg://localhost/app"
		},
	})
	if err != nil {
		t.Fatalf("laravel.New with DB: %v", err)
	}
	defer func() { _ = appWithDB.Close() }()

	stdout.Reset()
	stderr.Reset()
	if err := appWithDB.Call(appWithDB.Context(context.Background()), c, "fsm:audit", "-type", "order"); err != nil {
		t.Fatalf("app.Call fsm:audit: %v", err)
	}
	if !strings.Contains(stderr.String(), "No transitions found.") {
		t.Fatalf("expected empty audit notice from registered fsm:audit, got stderr=%q", stderr.String())
	}
}

func TestDiagramCommandBehavior(t *testing.T) {
	orderMachine := buildTestMachine(t)
	b2 := core.NewBuilder[string, string, struct{}]().
		Initial("draft").
		Final("published").
		Transition("draft", "publish", "published")
	articleMachine, err := b2.Build()
	if err != nil {
		t.Fatalf("build article machine: %v", err)
	}

	t.Run("single machine auto-selected mermaid", func(t *testing.T) {
		cmd := &diagramCommand{
			cfg: Config{
				Machines: map[string]DiagramExporter{"order": orderMachine},
			},
		}
		out, _, err := runCommandWithFlags(t, cmd)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if out != orderMachine.Mermaid() {
			t.Fatalf("got:\n%s\nwant:\n%s", out, orderMachine.Mermaid())
		}
	})

	t.Run("explicit machine and dot format", func(t *testing.T) {
		cmd := &diagramCommand{
			cfg: Config{
				Machines: map[string]DiagramExporter{
					"order":   orderMachine,
					"article": articleMachine,
				},
			},
		}
		out, _, err := runCommandWithFlags(t, cmd, "-machine", "article", "-format", "dot")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if out != articleMachine.DOT() {
			t.Fatalf("got:\n%s\nwant:\n%s", out, articleMachine.DOT())
		}
	})

	t.Run("multiple machines without -machine errors", func(t *testing.T) {
		cmd := &diagramCommand{
			cfg: Config{
				Machines: map[string]DiagramExporter{
					"order":   orderMachine,
					"article": articleMachine,
				},
			},
		}
		if _, _, err := runCommandWithFlags(t, cmd); err == nil {
			t.Fatal("expected error when multiple machines exist and -machine is omitted")
		}
	})

	t.Run("no machines registered errors", func(t *testing.T) {
		cmd := &diagramCommand{cfg: Config{}}
		if _, _, err := runCommandWithFlags(t, cmd); err == nil {
			t.Fatal("expected error when no machines registered")
		}
	})

	t.Run("unknown machine errors", func(t *testing.T) {
		cmd := &diagramCommand{
			cfg: Config{
				Machines: map[string]DiagramExporter{"order": orderMachine},
			},
		}
		if _, _, err := runCommandWithFlags(t, cmd, "-machine", "missing"); err == nil {
			t.Fatal("expected error for unknown machine")
		}
	})

	t.Run("unsupported format errors", func(t *testing.T) {
		cmd := &diagramCommand{
			cfg: Config{
				Machines: map[string]DiagramExporter{"order": orderMachine},
			},
		}
		if _, _, err := runCommandWithFlags(t, cmd, "-format", "svg"); err == nil {
			t.Fatal("expected error for unsupported format")
		}
	})

	t.Run("sortedMachineNames skips nil entries", func(t *testing.T) {
		names := sortedMachineNames(map[string]DiagramExporter{
			"order":  orderMachine,
			"broken": nil,
		})
		if len(names) != 1 || names[0] != "order" {
			t.Fatalf("expected only non-nil machine names, got %v", names)
		}
		cmd := &diagramCommand{
			cfg: Config{
				Machines: map[string]DiagramExporter{"broken": nil},
			},
		}
		if _, _, err := runCommandWithFlags(t, cmd); err == nil {
			t.Fatal("expected error when only nil machines are registered")
		}
	})
}

func TestPackageConfigCloneAndRegisterValidation(t *testing.T) {
	m := buildTestMachine(t)
	input := map[string]DiagramExporter{"order": m}
	pkg := New(Config{Schema: "fsm", TablePrefix: "app", Machines: input})
	input["mutated"] = m

	cfg := pkg.Config()
	if _, exists := cfg.Machines["mutated"]; exists {
		t.Fatal("expected New to clone Config.Machines")
	}
	cfg.Machines["other"] = m
	if _, exists := pkg.Config().Machines["other"]; exists {
		t.Fatal("expected Config() to return a cloned Machines map")
	}

	if _, err := NewRunnerFromPackage[string, string, struct{}](context.Background(), nil, m); err == nil {
		t.Fatal("expected error when pkg is nil")
	}

	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{name: "invalid schema", cfg: Config{Schema: "bad;schema"}},
		{name: "schema too long", cfg: Config{Schema: strings.Repeat("a", core.MaxSQLIdentifierLength+1)}},
		{name: "prefix too long", cfg: Config{TablePrefix: strings.Repeat("a", core.MaxTablePrefixLength+1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badPkg := New(tc.cfg)
			_, err := laravel.New(laravel.Options{
				Env:      config.NewEnv(nil),
				Packages: []laravel.Package{badPkg},
			})
			if !errors.Is(err, core.ErrInvalidIdentifier) {
				t.Fatalf("expected ErrInvalidIdentifier, got %v", err)
			}
		})
	}
}

type fixedClock struct {
	now time.Time
}

func (c *fixedClock) Now() time.Time {
	t := c.now
	c.now = c.now.Add(time.Second)
	return t
}

func TestAuditCommand(t *testing.T) {
	t.Run("empty audit log", func(t *testing.T) {
		store := core.NewMemoryStore()
		cmd := &auditCommand{storeOverride: store}
		_, stderr, err := runCommandWithFlags(t, cmd, "-type", "order", "-id", "ord-1")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(stderr, "No transitions found.") {
			t.Fatalf("expected empty notice on stderr, got: %q", stderr)
		}
	})

	t.Run("clamps limit at core.MaxAuditLimit", func(t *testing.T) {
		capturing := &limitCapturingStore{}
		cmd := &auditCommand{storeOverride: capturing}
		if _, _, err := runCommandWithFlags(t, cmd, "-limit", strconv.Itoa(core.MaxAuditLimit+500)); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if capturing.lastLimit != core.MaxAuditLimit {
			t.Fatalf("expected clamped limit %d, got %d", core.MaxAuditLimit, capturing.lastLimit)
		}
	})

	t.Run("table output with filters and desc ordering", func(t *testing.T) {
		store := core.NewMemoryStore()
		m := buildTestMachine(t)
		clk := &fixedClock{now: time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)}
		runner, err := core.NewRunner(store, m, core.WithRunnerClock[string, string, struct{}](clk))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		ctx := context.Background()
		if _, err := runner.Init(ctx, "order", "ord-1"); err != nil {
			t.Fatalf("Init: %v", err)
		}
		if _, err := runner.Fire(ctx, "order", "ord-1", "pay", struct{}{},
			core.WithActor("customer:42"),
			core.WithReason("paid by card"),
		); err != nil {
			t.Fatalf("Fire pay: %v", err)
		}
		if _, err := runner.Fire(ctx, "order", "ord-1", "ship", struct{}{},
			core.WithActor("warehouse:1"),
			core.WithReason("dispatched"),
		); err != nil {
			t.Fatalf("Fire ship: %v", err)
		}

		cmd := &auditCommand{storeOverride: store}
		out, _, err := runCommandWithFlags(t, cmd, "-type", "order", "-id", "ord-1", "-limit", "10", "-desc")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		for _, want := range []string{
			"Version", "Entity", "From", "Event", "To", "Actor", "Reason", "Created At",
			"order:ord-1", "pending", "pay", "paid", "customer:42", "paid by card",
			"ship", "shipped", "warehouse:1", "dispatched",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("expected %q in audit table output:\n%s", want, out)
			}
		}

		// Verify descending order places "ship" before "pay".
		shipIdx := strings.Index(out, "shipped")
		payIdx := strings.Index(out, "paid by card")
		if shipIdx < 0 || payIdx < 0 || shipIdx > payIdx {
			t.Fatalf("expected descending order (shipped before paid), got:\n%s", out)
		}
	})
}

type stubDBTX struct {
	core.DBTX
}

func TestTxExtractorAndStoreFromContext(t *testing.T) {
	t.Run("plain context returns nil", func(t *testing.T) {
		ctx := context.Background()
		if got := TxExtractor("")(ctx); got != nil {
			t.Fatalf("expected nil on plain context, got %v", got)
		}
		if got := TxExtractor("reporting")(ctx); got != nil {
			t.Fatalf("expected nil on plain context with named connection, got %v", got)
		}
	})

	t.Run("core.WithTx takes precedence", func(t *testing.T) {
		fake := &stubDBTX{}
		ctx := core.WithTx(context.Background(), fake)
		if got := TxExtractor("")(ctx); got != fake {
			t.Fatalf("expected core.WithTx value, got %v", got)
		}
		if got := TxExtractor("reporting")(ctx); got != fake {
			t.Fatalf("expected core.WithTx value for named connection, got %v", got)
		}
	})

	t.Run("named connection transaction isolation and dialect routing", func(t *testing.T) {
		pgDrv := &fakeLaravelDriver{scheme: "testpg", dialect: db.Postgres}
		myDrv := &fakeLaravelDriver{scheme: "testmy", dialect: db.MySQL}
		mariaDrv := &fakeLaravelDriver{scheme: "testmaria", dialect: db.MariaDB}
		sqliteDrv := &fakeLaravelDriver{scheme: "testsqlite", dialect: db.SQLite}

		app, err := laravel.New(laravel.Options{
			Env:     config.NewEnv(nil),
			Drivers: []db.Driver{pgDrv, myDrv, mariaDrv, sqliteDrv},
			Configure: func(cfg *config.Config, _ *config.Env) {
				cfg.Database.URL = "testpg://localhost/app"
				cfg.Database.Connections = map[string]config.Connection{
					"reporting": {URL: "testmy://localhost/reporting"},
					"mariadb":   {URL: "testmaria://localhost/maria"},
					"sqlite":    {URL: "testsqlite://localhost/local"},
				}
			},
		})
		if err != nil {
			t.Fatalf("laravel.New: %v", err)
		}
		defer func() { _ = app.Close() }()

		appCtx := app.Context(context.Background())

		// Outside transaction: TxExtractor returns nil on both default and named connections.
		if got := TxExtractor("")(appCtx); got != nil {
			t.Fatalf("expected nil outside tx for default connection, got %v", got)
		}
		if got := TxExtractor("reporting")(appCtx); got != nil {
			t.Fatalf("expected nil outside tx for named connection, got %v", got)
		}

		// Transaction on default connection must NOT leak non-tx *db.DB for "reporting".
		err = db.Transaction(appCtx, func(txCtx context.Context) error {
			if got := TxExtractor("")(txCtx); got == nil {
				t.Fatal("expected non-nil tx for default connection inside default tx")
			}
			if got := TxExtractor("reporting")(txCtx); got != nil {
				t.Fatalf("expected nil for 'reporting' inside default connection tx, got %v", got)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("default db.Transaction: %v", err)
		}

		// Transaction on "reporting" connection exposes tx for "reporting" and nil for other named connections.
		reportingCtx := db.Connection(appCtx, "reporting")
		err = db.Transaction(reportingCtx, func(txCtx context.Context) error {
			if got := TxExtractor("reporting")(txCtx); got == nil {
				t.Fatal("expected non-nil tx for 'reporting' inside reporting tx")
			}
			if got := TxExtractor("mariadb")(txCtx); got != nil {
				t.Fatalf("expected nil for 'mariadb' inside reporting tx, got %v", got)
			}
			if got := TxExtractor("")(txCtx); got == nil {
				t.Fatal("expected non-nil tx for TxExtractor(\"\") matching reporting txCtx")
			}
			if got := TxExtractor("")(db.Outside(txCtx)); got != nil {
				t.Fatalf("expected nil after db.Outside, got %v", got)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("reporting db.Transaction: %v", err)
		}

		// StoreFromContext on plain context.Background() returns ErrDatabaseUnavailable without panicking.
		if _, err := StoreFromContext(context.Background(), Config{}); !errors.Is(err, ErrDatabaseUnavailable) {
			t.Fatalf("expected ErrDatabaseUnavailable on background context, got %v", err)
		}
		if err := migrateFromContext(context.Background(), Config{}); !errors.Is(err, ErrDatabaseUnavailable) {
			t.Fatalf("expected ErrDatabaseUnavailable from migrateFromContext, got %v", err)
		}

		// Supported dialects resolve stores and runners cleanly.
		m := buildTestMachine(t)
		for _, tc := range []struct {
			name string
			cfg  Config
		}{
			{name: "postgres", cfg: Config{Schema: "fsm", TablePrefix: "app"}},
			{name: "mysql", cfg: Config{Connection: "reporting", TablePrefix: "app"}},
			{name: "mariadb", cfg: Config{Connection: "mariadb"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pkg := New(tc.cfg)
				if _, err := pkg.Store(appCtx); err != nil {
					t.Fatalf("pkg.Store: %v", err)
				}
				if _, err := NewRunner(appCtx, tc.cfg, m); err != nil {
					t.Fatalf("NewRunner: %v", err)
				}
			})
		}

		// Unsupported dialect returns ErrUnsupportedDialect.
		if _, err := StoreFromContext(appCtx, Config{Connection: "sqlite"}); !errors.Is(err, ErrUnsupportedDialect) {
			t.Fatalf("expected ErrUnsupportedDialect from StoreFromContext, got %v", err)
		}
		if err := migrateFromContext(appCtx, Config{Schema: "fsm", TablePrefix: "app"}); err != nil {
			t.Fatalf("migrateFromContext postgres: %v", err)
		}
		if err := migrateFromContext(appCtx, Config{Connection: "reporting", TablePrefix: "app"}); err != nil {
			t.Fatalf("migrateFromContext mysql: %v", err)
		}
		if err := migrateFromContext(appCtx, Config{Connection: "reporting", Schema: "fsm"}); !errors.Is(err, ErrSchemaUnsupported) {
			t.Fatalf("expected ErrSchemaUnsupported from migrateFromContext on mysql, got %v", err)
		}
		if _, err := StoreFromContext(appCtx, Config{Connection: "reporting", Schema: "fsm"}); !errors.Is(err, ErrSchemaUnsupported) {
			t.Fatalf("expected ErrSchemaUnsupported from StoreFromContext on mysql, got %v", err)
		}
		if err := migrateFromContext(appCtx, Config{Connection: "sqlite"}); !errors.Is(err, ErrUnsupportedDialect) {
			t.Fatalf("expected ErrUnsupportedDialect from migrateFromContext, got %v", err)
		}
	})
}

func TestDefaultStoreDoesNotLeakNamedTxAndAfterCommitScheduler(t *testing.T) {
	pgDrv := &recordingLaravelDriver{scheme: "recpg", dialect: db.Postgres}
	myDrv := &recordingLaravelDriver{scheme: "recmy", dialect: db.MySQL}

	app, err := laravel.New(laravel.Options{
		Env:     config.NewEnv(nil),
		Drivers: []db.Driver{pgDrv, myDrv},
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.Database.URL = "recpg://localhost/app"
			cfg.Database.Connections = map[string]config.Connection{
				"reporting": {URL: "recmy://localhost/reporting"},
			}
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer func() { _ = app.Close() }()

	appCtx := app.Context(context.Background())

	defaultStore, err := StoreFromContext(appCtx, Config{})
	if err != nil {
		t.Fatalf("StoreFromContext default: %v", err)
	}

	// Execute defaultStore.Audit inside a "reporting" transaction; the query must run
	// on the default postgres pool (NOT inside the reporting mysql transaction).
	reportingCtx := db.Connection(appCtx, "reporting")
	err = db.Transaction(reportingCtx, func(txCtx context.Context) error {
		pgDrv.reset()
		myDrv.reset()
		if _, auditErr := defaultStore.Audit(txCtx, core.AuditQuery{}); auditErr != nil {
			return auditErr
		}
		if pgDrv.queryCount() != 1 {
			t.Fatalf("expected default store query on postgres pool, got pg=%d my=%d", pgDrv.queryCount(), myDrv.queryCount())
		}
		if pgDrv.txQueryCount() != 0 {
			t.Fatal("reporting transaction leaked into default postgres store")
		}
		if myDrv.queryCount() != 0 {
			t.Fatalf("expected 0 queries on reporting mysql driver, got %d", myDrv.queryCount())
		}
		return nil
	})
	if err != nil {
		t.Fatalf("reporting transaction: %v", err)
	}

	// Verify NewRunnerFromPackage wires db.AfterCommit so hooks wait for commit and drop on rollback.
	m := buildTestMachine(t)
	pkg := New(Config{Connection: "reporting"})

	rollbackErr := errors.New("abort outer tx")
	var afterCommitCalls int
	err = db.Transaction(reportingCtx, func(txCtx context.Context) error {
		extStore := &externalTxMemoryStore{inner: core.NewMemoryStore()}
		if createErr := extStore.Create(txCtx, core.Instance{
			EntityType:   "order",
			EntityID:     "ord-rb",
			CurrentState: "pending",
			Version:      1,
			CreatedAt:    time.Now().UTC(),
			UpdatedAt:    time.Now().UTC(),
		}); createErr != nil {
			return createErr
		}
		r, rErr := core.NewRunner(extStore, m,
			core.WithAfterCommitScheduler[string, string, struct{}](db.AfterCommit),
			core.WithAfterCommit[string, string, struct{}](func(context.Context, core.TransitionRecord, struct{}) error {
				afterCommitCalls++
				return nil
			}),
		)
		if rErr != nil {
			return rErr
		}
		if _, fErr := r.Fire(txCtx, "order", "ord-rb", "pay", struct{}{}); fErr != nil {
			return fErr
		}
		if afterCommitCalls != 0 {
			t.Fatal("AfterCommit must not fire before outer tx commits")
		}
		return rollbackErr
	})
	if !errors.Is(err, rollbackErr) {
		t.Fatalf("expected rollbackErr, got %v", err)
	}
	if afterCommitCalls != 0 {
		t.Fatal("AfterCommit must be discarded when outer tx rolls back")
	}

	// Now verify NewRunnerFromPackage succeeds and commits hooks when outer tx commits.
	err = db.Transaction(reportingCtx, func(txCtx context.Context) error {
		_, rErr := NewRunnerFromPackage(txCtx, pkg, m,
			core.WithAfterCommit[string, string, struct{}](func(context.Context, core.TransitionRecord, struct{}) error {
				afterCommitCalls++
				return nil
			}),
		)
		return rErr
	})
	if err != nil {
		t.Fatalf("NewRunnerFromPackage in reporting tx: %v", err)
	}

	// Trigger db.AfterCommit directly with a real scheduler commit path.
	committedCalled := 0
	err = db.Transaction(reportingCtx, func(txCtx context.Context) error {
		extStore := &externalTxMemoryStore{inner: core.NewMemoryStore()}
		if createErr := extStore.Create(txCtx, core.Instance{
			EntityType:   "order",
			EntityID:     "ord-ok",
			CurrentState: "pending",
			Version:      1,
			CreatedAt:    time.Now().UTC(),
			UpdatedAt:    time.Now().UTC(),
		}); createErr != nil {
			return createErr
		}
		r, rErr := core.NewRunner(extStore, m,
			core.WithAfterCommitScheduler[string, string, struct{}](db.AfterCommit),
			core.WithAfterCommit[string, string, struct{}](func(context.Context, core.TransitionRecord, struct{}) error {
				committedCalled++
				return nil
			}),
		)
		if rErr != nil {
			return rErr
		}
		if _, fErr := r.Fire(txCtx, "order", "ord-ok", "pay", struct{}{}); fErr != nil {
			return fErr
		}
		if committedCalled != 0 {
			t.Fatal("AfterCommit must not fire inside tx before commit")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("commit tx: %v", err)
	}
	if committedCalled != 1 {
		t.Fatalf("expected AfterCommit fired once after outer tx commit, got %d", committedCalled)
	}
}

func TestRound2LaravelRegressions(t *testing.T) {
	created := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	pgDrv := &recordingLaravelDriver{scheme: "r2pg", dialect: db.Postgres, rowCreated: created}
	myDrv := &recordingLaravelDriver{scheme: "r2my", dialect: db.MySQL, rowCreated: created}

	app, err := laravel.New(laravel.Options{
		Env:     config.NewEnv(nil),
		Drivers: []db.Driver{pgDrv, myDrv},
		Configure: func(cfg *config.Config, _ *config.Env) {
			cfg.Database.URL = "r2pg://localhost/app"
			cfg.Database.Connections = map[string]config.Connection{
				"reporting": {URL: "r2my://localhost/reporting"},
			}
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer func() { _ = app.Close() }()

	appCtx := app.Context(context.Background())
	reportingCtx := db.Connection(appCtx, "reporting")
	m := buildTestMachine(t)

	t.Run("named connection StoreFromContext ignores default tx", func(t *testing.T) {
		reportingStore, err := StoreFromContext(appCtx, Config{Connection: "reporting"})
		if err != nil {
			t.Fatalf("StoreFromContext reporting: %v", err)
		}
		err = db.Transaction(appCtx, func(defaultTxCtx context.Context) error {
			pgDrv.reset()
			myDrv.reset()
			if _, auditErr := reportingStore.Audit(defaultTxCtx, core.AuditQuery{}); auditErr != nil {
				return auditErr
			}
			if myDrv.queryCount() != 1 || myDrv.txQueryCount() != 0 {
				t.Fatalf("expected reporting query outside tx on mysql pool, got queries=%d txQueries=%d", myDrv.queryCount(), myDrv.txQueryCount())
			}
			if pgDrv.queryCount() != 0 {
				t.Fatalf("expected 0 queries on default postgres pool, got %d", pgDrv.queryCount())
			}
			return nil
		})
		if err != nil {
			t.Fatalf("default transaction: %v", err)
		}
	})

	t.Run("NewRunner with WithAfterCommit and manual core.WithTx returns ErrAfterCommitInExternalTx without firing hooks", func(t *testing.T) {
		pgDrv.reset()
		hookCalls := 0
		r, err := NewRunner(appCtx, Config{}, m,
			core.WithAfterCommit[string, string, struct{}](func(context.Context, core.TransitionRecord, struct{}) error {
				hookCalls++
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}

		rawDB := sql.OpenDB(recordingConnector{drv: pgDrv})
		defer func() { _ = rawDB.Close() }()
		manualTx, err := rawDB.BeginTx(appCtx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = manualTx.Rollback() }()

		res, err := r.Fire(core.WithTx(appCtx, manualTx), "order", "ord-manual", "pay", struct{}{})
		if !errors.Is(err, core.ErrAfterCommitInExternalTx) {
			t.Fatalf("expected ErrAfterCommitInExternalTx, got %v", err)
		}
		if res.Instance.Version != 0 {
			t.Fatalf("expected zero FireResult, got %+v", res)
		}
		if hookCalls != 0 {
			t.Fatalf("expected 0 AfterCommit hook calls, got %d", hookCalls)
		}
		if pgDrv.commitCount() != 0 {
			t.Fatalf("expected manual tx not committed, got %d commits", pgDrv.commitCount())
		}
		if pgDrv.txQueryCount() != 0 {
			t.Fatalf("expected manual core.WithTx rejected BEFORE any SQL queries, got txQueries=%d", pgDrv.txQueryCount())
		}
	})

	t.Run("AsCommitted participates in transaction and runs AfterCommit immediately", func(t *testing.T) {
		pgDrv.reset()
		txConn, err := db.From(appCtx).Begin(appCtx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		defer func() { _ = txConn.Rollback(appCtx) }()

		asCommittedCtx := txConn.AsCommitted().Context(appCtx)
		st, err := StoreFromContext(asCommittedCtx, Config{})
		if err != nil {
			t.Fatalf("StoreFromContext: %v", err)
		}
		if _, err := st.Audit(asCommittedCtx, core.AuditQuery{}); err != nil {
			t.Fatalf("Audit in AsCommitted: %v", err)
		}
		if pgDrv.txQueryCount() != 1 {
			t.Fatalf("expected StoreFromContext to join AsCommitted tx, got queryCount=%d txQueryCount=%d", pgDrv.queryCount(), pgDrv.txQueryCount())
		}

		hookCalls := 0
		r, err := NewRunner(asCommittedCtx, Config{}, m,
			core.WithAfterCommit[string, string, struct{}](func(context.Context, core.TransitionRecord, struct{}) error {
				hookCalls++
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		pgDrv.reset()
		res, err := r.Fire(asCommittedCtx, "order", "ord-as-committed", "pay", struct{}{})
		if err != nil {
			t.Fatalf("Fire in AsCommitted: %v", err)
		}
		if res.Instance.State != "paid" || res.Instance.Version != 2 {
			t.Fatalf("unexpected Fire result: %+v", res)
		}
		if pgDrv.txQueryCount() == 0 {
			t.Fatal("expected Runner.Fire to execute inside AsCommitted tx")
		}
		if hookCalls != 1 {
			t.Fatalf("expected AfterCommit to fire immediately under AsCommitted, got %d", hookCalls)
		}

		// Also verify named connection AsCommitted does not leak into default store.
		repTx, err := db.From(reportingCtx).Begin(reportingCtx)
		if err != nil {
			t.Fatalf("reporting Begin: %v", err)
		}
		defer func() { _ = repTx.Rollback(reportingCtx) }()
		repAsCommittedCtx := repTx.AsCommitted().Context(reportingCtx)
		pgDrv.reset()
		myDrv.reset()
		if _, err := st.Audit(repAsCommittedCtx, core.AuditQuery{}); err != nil {
			t.Fatalf("default Audit in reporting AsCommitted: %v", err)
		}
		if pgDrv.txQueryCount() != 0 || myDrv.queryCount() != 0 {
			t.Fatalf("expected reporting AsCommitted isolated from default store, got pgTx=%d my=%d", pgDrv.txQueryCount(), myDrv.queryCount())
		}
	})

	t.Run("manual WithTx laravel db honored and custom scheduler overrides validator", func(t *testing.T) {
		txDB, err := db.From(appCtx).Begin(appCtx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		defer func() { _ = txDB.Rollback(appCtx) }()

		manualCtx := core.WithTx(appCtx, txDB)
		st, err := StoreFromContext(manualCtx, Config{})
		if err != nil {
			t.Fatalf("StoreFromContext: %v", err)
		}
		pgDrv.reset()
		if _, err := st.Audit(manualCtx, core.AuditQuery{}); err != nil {
			t.Fatalf("Audit in manual core.WithTx(txDB): %v", err)
		}
		if pgDrv.txQueryCount() == 0 {
			t.Fatal("expected manual core.WithTx(*db.DB) to execute on transaction")
		}

		var customScheduled bool
		r, err := NewRunner(appCtx, Config{}, m,
			core.WithAfterCommitScheduler[string, string, struct{}](func(_ context.Context, run func(context.Context) error) error {
				customScheduled = true
				return run(context.Background())
			}),
			core.WithAfterCommit[string, string, struct{}](func(context.Context, core.TransitionRecord, struct{}) error {
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		if _, err := r.Fire(manualCtx, "order", "ord-override", "pay", struct{}{}); err != nil {
			t.Fatalf("Fire with overridden scheduler failed: %v", err)
		}
		if !customScheduled {
			t.Fatal("expected custom AfterCommit scheduler to override Laravel validator")
		}
	})

	t.Run("ended Laravel tx surfaces ErrTransactionEnded instead of falling back to pool", func(t *testing.T) {
		var endedCtx context.Context
		if err := db.Transaction(appCtx, func(txCtx context.Context) error {
			endedCtx = txCtx
			return nil
		}); err != nil {
			t.Fatalf("db.Transaction: %v", err)
		}
		st, err := StoreFromContext(appCtx, Config{})
		if err != nil {
			t.Fatalf("StoreFromContext: %v", err)
		}
		if _, err := st.Audit(endedCtx, core.AuditQuery{}); !errors.Is(err, db.ErrTransactionEnded) {
			t.Fatalf("expected ErrTransactionEnded on stale committed txCtx, got %v", err)
		}
		if _, err := st.Audit(db.Outside(endedCtx), core.AuditQuery{}); err != nil {
			t.Fatalf("expected db.Outside(endedCtx) to execute on pool cleanly, got %v", err)
		}
	})
}

type externalTxMemoryStore struct {
	inner *core.MemoryStore
}

type limitCapturingStore struct {
	lastLimit int
}

func (s *limitCapturingStore) Create(context.Context, core.Instance) error { return nil }
func (s *limitCapturingStore) Load(context.Context, string, string) (core.Instance, error) {
	return core.Instance{}, core.ErrEntityNotFound
}
func (s *limitCapturingStore) Transition(context.Context, core.TransitionRequest, core.TransitionHook) (core.TransitionResult, error) {
	return core.TransitionResult{}, nil
}
func (s *limitCapturingStore) Audit(_ context.Context, q core.AuditQuery) ([]core.TransitionRecord, error) {
	s.lastLimit = q.Limit
	return nil, nil
}

func (s *externalTxMemoryStore) Create(ctx context.Context, inst core.Instance) error {
	return s.inner.Create(ctx, inst)
}

func (s *externalTxMemoryStore) Load(ctx context.Context, entityType, entityID string) (core.Instance, error) {
	return s.inner.Load(ctx, entityType, entityID)
}

func (s *externalTxMemoryStore) Audit(ctx context.Context, q core.AuditQuery) ([]core.TransitionRecord, error) {
	return s.inner.Audit(ctx, q)
}

func (s *externalTxMemoryStore) Transition(ctx context.Context, req core.TransitionRequest, txHook core.TransitionHook) (core.TransitionResult, error) {
	res, err := s.inner.Transition(ctx, req, txHook)
	if err != nil {
		return core.TransitionResult{}, err
	}
	res.Committed = false
	return res, nil
}

type recordingLaravelDriver struct {
	scheme     string
	dialect    db.Dialect
	rowCreated time.Time
	queries    int
	txQueries  int
	commits    int
}

func (d *recordingLaravelDriver) Schemes() []string          { return []string{d.scheme} }
func (d *recordingLaravelDriver) Failure(_ error) db.Failure { return db.OtherFailure }
func (d *recordingLaravelDriver) Code(_ error) string        { return "" }
func (d *recordingLaravelDriver) reset()                     { d.queries = 0; d.txQueries = 0; d.commits = 0 }
func (d *recordingLaravelDriver) queryCount() int            { return d.queries }
func (d *recordingLaravelDriver) txQueryCount() int          { return d.txQueries }
func (d *recordingLaravelDriver) commitCount() int           { return d.commits }
func (d *recordingLaravelDriver) Open(_ db.Config) (*sql.DB, db.Dialect, error) {
	return sql.OpenDB(recordingConnector{drv: d}), d.dialect, nil
}

type recordingConnector struct{ drv *recordingLaravelDriver }

func (c recordingConnector) Connect(_ context.Context) (driver.Conn, error) {
	return &recordingConn{drv: c.drv}, nil
}
func (recordingConnector) Driver() driver.Driver { return nil }

type recordingConn struct {
	drv  *recordingLaravelDriver
	inTx bool
}

func (*recordingConn) Prepare(_ string) (driver.Stmt, error) { return nil, nil }
func (*recordingConn) Close() error                          { return nil }
func (c *recordingConn) Begin() (driver.Tx, error) {
	c.inTx = true
	return &recordingTx{conn: c}, nil
}
func (c *recordingConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.inTx = true
	return &recordingTx{conn: c}, nil
}
func (c *recordingConn) ExecContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}
func (c *recordingConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.drv.queries++
	if c.inTx {
		c.drv.txQueries++
	}
	if !c.drv.rowCreated.IsZero() {
		if strings.Contains(query, "RETURNING") {
			return &staticRows{
				cols: []string{"metadata", "created_at"},
				data: [][]driver.Value{{
					[]byte(`{}`), c.drv.rowCreated,
				}},
			}, nil
		}
		if strings.Contains(query, "fsm_instances") {
			return &staticRows{
				cols: []string{"entity_type", "entity_id", "current_state", "version", "metadata", "created_at", "updated_at"},
				data: [][]driver.Value{{
					"order", "ord-1", "pending", int64(1), []byte(`{}`), c.drv.rowCreated, c.drv.rowCreated,
				}},
			}, nil
		}
	}
	return fakeRows{}, nil
}

type staticRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *staticRows) Columns() []string { return r.cols }
func (r *staticRows) Close() error      { return nil }
func (r *staticRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

type recordingTx struct{ conn *recordingConn }

func (t *recordingTx) Commit() error {
	t.conn.inTx = false
	t.conn.drv.commits++
	return nil
}
func (t *recordingTx) Rollback() error { t.conn.inTx = false; return nil }

type fakeLaravelDriver struct {
	scheme  string
	dialect db.Dialect
}

func (d *fakeLaravelDriver) Schemes() []string { return []string{d.scheme} }

func (d *fakeLaravelDriver) Open(_ db.Config) (*sql.DB, db.Dialect, error) {
	return sql.OpenDB(fakeConnector{}), d.dialect, nil
}

func (d *fakeLaravelDriver) Failure(_ error) db.Failure { return db.OtherFailure }

func (d *fakeLaravelDriver) Code(_ error) string { return "" }

type fakeConnector struct{}

func (fakeConnector) Connect(_ context.Context) (driver.Conn, error) { return fakeConn{}, nil }
func (fakeConnector) Driver() driver.Driver                          { return nil }

type fakeConn struct{}

func (fakeConn) Prepare(_ string) (driver.Stmt, error) { return nil, nil }
func (fakeConn) Close() error                          { return nil }
func (fakeConn) Begin() (driver.Tx, error)             { return fakeTx{}, nil }
func (fakeConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	return fakeTx{}, nil
}
func (fakeConn) ExecContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}
func (fakeConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(query, "GET_LOCK") || strings.Contains(query, "RELEASE_LOCK") {
		return &staticRows{cols: []string{"ok"}, data: [][]driver.Value{{int64(1)}}}, nil
	}
	return fakeRows{}, nil
}

type fakeRows struct{}

func (fakeRows) Columns() []string {
	return []string{"id", "entity_type", "entity_id", "from_state", "event", "to_state", "version", "actor", "reason", "metadata", "created_at"}
}
func (fakeRows) Close() error                { return nil }
func (fakeRows) Next(_ []driver.Value) error { return io.EOF }

type fakeTx struct{}

func (fakeTx) Commit() error   { return nil }
func (fakeTx) Rollback() error { return nil }
