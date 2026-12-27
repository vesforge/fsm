package fsm

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"flag"
	"io"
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
			if got := TxExtractor("")(db.Outside(txCtx)); got != nil {
				t.Fatalf("expected nil after db.Outside, got %v", got)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("reporting db.Transaction: %v", err)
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
		if err := migrateFromContext(appCtx, Config{Connection: "sqlite"}); !errors.Is(err, ErrUnsupportedDialect) {
			t.Fatalf("expected ErrUnsupportedDialect from migrateFromContext, got %v", err)
		}
	})
}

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
func (fakeConn) QueryContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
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
