package fsm

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"

	"github.com/vesforge/fsm/core"
)

const defaultAuditLimit = 50

var (
	_ laravel.Command = (*diagramCommand)(nil)
	_ laravel.Command = (*auditCommand)(nil)
)

// diagramCommand implements fsm:diagram. go.laravel.com shallow-copies each registered
// Command struct before binding Flags and calling Run, isolating flag state per invocation.
type diagramCommand struct {
	cfg     Config
	machine string
	format  string
}

func (*diagramCommand) Name() string { return "fsm:diagram" }

func (*diagramCommand) Description() string {
	return "Export a registered finite state machine diagram as Mermaid or Graphviz DOT"
}

func (cmd *diagramCommand) Flags(flags *flag.FlagSet) {
	flags.StringVar(&cmd.machine, "machine", "", "Registered machine name to export (optional when only one machine is configured)")
	flags.StringVar(&cmd.format, "format", "mermaid", "Output format: mermaid or dot")
}

func (cmd *diagramCommand) Run(_ context.Context, c *console.Console) error {
	names := sortedMachineNames(cmd.cfg.Machines)
	if len(names) == 0 {
		return errors.New("fsm/laravel: no machines registered in Config.Machines")
	}

	target := strings.TrimSpace(cmd.machine)
	if target == "" {
		if len(names) == 1 {
			target = names[0]
		} else {
			return fmt.Errorf("fsm/laravel: -machine is required when multiple machines are registered (available: %s)", strings.Join(names, ", "))
		}
	}

	exporter, ok := cmd.cfg.Machines[target]
	if !ok || isNilExporter(exporter) {
		return fmt.Errorf("fsm/laravel: unknown machine %q (available: %s)", target, strings.Join(names, ", "))
	}

	var out string
	switch strings.ToLower(strings.TrimSpace(cmd.format)) {
	case "", "mermaid":
		out = exporter.Mermaid()
	case "dot":
		out = exporter.DOT()
	default:
		return fmt.Errorf("fsm/laravel: unsupported diagram format %q (expected mermaid or dot)", cmd.format)
	}

	_, err := fmt.Fprintln(c.Stdout(), strings.TrimRight(out, "\r\n"))
	return err
}

func isNilExporter(e DiagramExporter) bool {
	if e == nil {
		return true
	}
	rv := reflect.ValueOf(e)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func sortedMachineNames(machines map[string]DiagramExporter) []string {
	names := make([]string, 0, len(machines))
	for name, exporter := range machines {
		if isNilExporter(exporter) {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// auditCommand implements fsm:audit. go.laravel.com shallow-copies each registered
// Command struct before binding Flags and calling Run, isolating flag state per invocation.
type auditCommand struct {
	cfg           Config
	entityType    string
	entityID      string
	limit         int
	offset        int
	afterVersion  int64
	desc          bool
	storeOverride core.Store
}

func (*auditCommand) Name() string { return "fsm:audit" }

func (*auditCommand) Description() string {
	return "Inspect the transition audit log for FSM entities"
}

func (cmd *auditCommand) Flags(flags *flag.FlagSet) {
	flags.StringVar(&cmd.entityType, "type", "", "Filter transitions by entity type")
	flags.StringVar(&cmd.entityID, "id", "", "Filter transitions by entity ID")
	flags.IntVar(&cmd.limit, "limit", defaultAuditLimit, "Maximum number of transition records to return")
	flags.IntVar(&cmd.offset, "offset", 0, "Number of transition records to skip (clamped to core.MaxAuditOffset)")
	flags.Int64Var(&cmd.afterVersion, "after-version", 0, "Only return transitions with version greater than this value")
	flags.BoolVar(&cmd.desc, "desc", false, "Order transitions newest-first")
}

func (cmd *auditCommand) Run(ctx context.Context, c *console.Console) error {
	store := cmd.storeOverride
	if store == nil {
		var err error
		store, err = StoreFromContext(ctx, cmd.cfg)
		if err != nil {
			return err
		}
	}

	limit := cmd.limit
	if limit <= 0 {
		limit = defaultAuditLimit
	} else if limit > core.MaxAuditLimit {
		limit = core.MaxAuditLimit
	}

	offset := cmd.offset
	if offset < 0 {
		return fmt.Errorf("fsm/laravel: -offset must be >= 0, got %d", offset)
	}
	if offset > core.MaxAuditOffset {
		offset = core.MaxAuditOffset
	}
	if cmd.afterVersion < 0 {
		return fmt.Errorf("fsm/laravel: -after-version must be >= 0, got %d", cmd.afterVersion)
	}

	records, err := store.Audit(ctx, core.AuditQuery{
		EntityType:   strings.TrimSpace(cmd.entityType),
		EntityID:     strings.TrimSpace(cmd.entityID),
		Limit:        limit,
		Offset:       offset,
		AfterVersion: cmd.afterVersion,
		Descending:   cmd.desc,
	})
	if err != nil {
		return err
	}

	if len(records) == 0 {
		c.Info("No transitions found.")
		return nil
	}

	rows := make([][]string, 0, len(records))
	for _, rec := range records {
		rows = append(rows, []string{
			strconv.FormatInt(rec.Version, 10),
			sanitizeCell(rec.EntityType + ":" + rec.EntityID),
			sanitizeCell(rec.FromState),
			sanitizeCell(rec.Event),
			sanitizeCell(rec.ToState),
			sanitizeCell(rec.Actor),
			sanitizeCell(rec.Reason),
			rec.CreatedAt.UTC().Format(time.RFC3339),
		})
	}

	c.Table([]string{"Version", "Entity", "From", "Event", "To", "Actor", "Reason", "Created At"}, rows)
	return nil
}

// sanitizeCell replaces control characters, ANSI escape sequences' bytes and
// Unicode line separators with spaces so audit data cannot forge terminal output.
func sanitizeCell(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == 0x7f, r < 0x20, r >= 0x80 && r <= 0x9f, r == 0x2028, r == 0x2029:
			return ' '
		}
		return r
	}, s)
}
