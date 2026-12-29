package sqlscan

import (
	"reflect"
	"strings"
	"testing"
)

func TestSplitPostgres(t *testing.T) {
	got := Split(`-- c;
SELECT E'it\'s;ok', 'plain\' ; SELECT 2;
SELECT $a$ x;y $a$; /* n /* ; */ ; */ SELECT "q;""x";`, Postgres)
	want := []string{
		`-- c;
SELECT E'it\'s;ok', 'plain\'`,
		`SELECT 2`,
		`SELECT $a$ x;y $a$`,
		`/* n /* ; */ ; */ SELECT "q;""x"`,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v\nwant %#v", got, want)
	}
}

func TestSplitMySQL(t *testing.T) {
	got := Split("SELECT 'a\\';b'; # c;d\nSELECT `x;``y`; -- c;\nSELECT 1; --2;3", MySQL)
	want := []string{"SELECT 'a\\';b'", "# c;d\nSELECT `x;``y`", "-- c;\nSELECT 1", "--2", "3"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v\nwant %#v", got, want)
	}
}

func TestRewriteSkipsLiteralsAndComments(t *testing.T) {
	in := `CREATE INDEX x ON fsm_t (a); -- ON fsm_t
SELECT 'ON fsm_t ', E'ON fsm_t \' ON fsm_t ', $$ON fsm_t $$ FROM "ON fsm_t " WHERE y = 1 ON fsm_t (b)`
	out := Rewrite(in, Postgres, func(code string) string { return strings.ReplaceAll(code, "ON fsm_t ", "ON T ") })
	if strings.Count(out, "ON T ") != 2 || strings.Count(out, "ON fsm_t ") != 5 {
		t.Fatalf("unexpected rewrite: %s", out)
	}
}
