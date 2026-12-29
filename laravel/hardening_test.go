package fsm

import (
	"context"
	"strings"
	"testing"

	"go.laravel.com/db"

	"github.com/vesforge/fsm/core"
)

type queryCapturingStore struct {
	limitCapturingStore
	last core.AuditQuery
}

func (s *queryCapturingStore) Audit(_ context.Context, q core.AuditQuery) ([]core.TransitionRecord, error) {
	s.last = q
	return nil, nil
}

func TestSanitizeCell(t *testing.T) {
	in := "a\x1b[31mred\x1b[0m\nb\r\x00c\u2028d\u0085e\x7ff"
	got := sanitizeCell(in)
	for _, bad := range []string{"\x1b", "\n", "\r", "\x00", "\u2028", "\u0085", "\x7f"} {
		if strings.Contains(got, bad) {
			t.Fatalf("sanitizeCell left %q in %q", bad, got)
		}
	}
	if !strings.Contains(got, "red") || sanitizeCell("plain text é") != "plain text é" {
		t.Fatalf("sanitizeCell must keep printable text, got %q", got)
	}
}

func TestIsTransactionHandleRecoversFromPanics(t *testing.T) {
	if isTransactionHandle(context.Background(), nil) {
		t.Fatal("nil conn must not be a transaction handle")
	}
	// A zero-value handle has no pool or context wiring; must never panic.
	if isTransactionHandle(context.Background(), &db.DB{}) {
		t.Fatal("zero-value handle must not be a transaction handle")
	}
}

func TestAuditCommandOffsetAndAfterVersionFlags(t *testing.T) {
	st := &queryCapturingStore{}
	cmd := &auditCommand{storeOverride: st}
	if _, _, err := runCommandWithFlags(t, cmd, "-offset", "7", "-after-version", "3", "-id", "x"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if st.last.Offset != 7 || st.last.AfterVersion != 3 || st.last.EntityID != "x" {
		t.Fatalf("flags not forwarded: %+v", st.last)
	}
	if _, _, err := runCommandWithFlags(t, &auditCommand{storeOverride: st}, "-offset", "-1"); err == nil {
		t.Fatal("expected error for negative -offset")
	}
	if _, _, err := runCommandWithFlags(t, &auditCommand{storeOverride: st}, "-after-version", "-1"); err == nil {
		t.Fatal("expected error for negative -after-version")
	}
}
