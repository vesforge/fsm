package core_test

import (
	"context"
	"strings"
	"testing"

	"github.com/vesforge/fsm/core"
)

func TestDiagramMermaidAndDOT(t *testing.T) {
	guard := func(context.Context, core.TransitionContext[string, string, struct{}]) (bool, error) {
		return true, nil
	}

	m, err := core.NewBuilder[string, string, struct{}]().
		Initial("pending").
		Final("completed").
		Transition("pending", "start", "in_progress").
		Transition("in_progress", "pause", "in-progress", core.WithGuard("is_valid", guard), core.WithGuard("", guard)).
		Transition("in-progress", "resume", "in progress").
		Transition("in progress", "finish", "completed").
		Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	mermaid1 := m.Mermaid()
	mermaid2 := m.Mermaid()
	if mermaid1 != mermaid2 {
		t.Fatalf("Mermaid output not deterministic:\n%s\n---\n%s", mermaid1, mermaid2)
	}

	for _, want := range []string{
		"stateDiagram-v2",
		"    [*] --> pending",
		"    state \"in progress\" as in_progress_2",
		"    state \"in-progress\" as in_progress_3",
		"    in_progress --> in_progress_3 : pause [is_valid &amp;&amp; guard]",
		"    in_progress_3 --> in_progress_2 : resume",
		"    in_progress_2 --> completed : finish",
		"    completed --> [*]",
	} {
		if !strings.Contains(mermaid1, want) {
			t.Fatalf("Mermaid output missing %q:\n%s", want, mermaid1)
		}
	}

	dot1 := m.DOT()
	dot2 := m.DOT()
	if dot1 != dot2 {
		t.Fatalf("DOT output not deterministic:\n%s\n---\n%s", dot1, dot2)
	}

	for _, want := range []string{
		"digraph fsm {",
		"  __start [shape=point, width=0.15];",
		"  __start -> \"pending\";",
		"  \"completed\" [shape=doublecircle];",
		"  \"pending\" [shape=box, style=rounded];",
		"  \"in_progress\" -> \"in-progress\" [label=\"pause [is_valid && guard]\"];",
		"}",
	} {
		if !strings.Contains(dot1, want) {
			t.Fatalf("DOT output missing %q:\n%s", want, dot1)
		}
	}
}

func TestDiagramEscaping(t *testing.T) {
	m, err := core.NewBuilder[string, string, struct{}]().
		Initial(`start "1"`).
		Final(`done\end`).
		Transition(`start "1"`, "go\nnow", `done\end`).
		Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	mermaid := m.Mermaid()
	if !strings.Contains(mermaid, `state "start &quot;1&quot;" as start_1`) {
		t.Fatalf("expected escaped Mermaid alias, got:\n%s", mermaid)
	}
	if !strings.Contains(mermaid, `state "done\\end" as done_end`) {
		t.Fatalf("expected escaped backslash in Mermaid alias, got:\n%s", mermaid)
	}
	if !strings.Contains(mermaid, "go now") {
		t.Fatalf("expected sanitized newline in Mermaid label, got:\n%s", mermaid)
	}

	dot := m.DOT()
	if !strings.Contains(dot, `label="go\nnow"`) {
		t.Fatalf("expected escaped newline in DOT label, got:\n%s", dot)
	}
	if !strings.Contains(dot, `"done\\end" [shape=doublecircle];`) {
		t.Fatalf("expected escaped backslash in DOT node, got:\n%s", dot)
	}
}

func TestDiagramReservedKeywordsAndCollisions(t *testing.T) {
	m, err := core.NewBuilder[string, string, struct{}]().
		Initial("__start").
		State("end").
		State("state").
		State("note").
		State("direction").
		State("class").
		State("classDef").
		State("style").
		State("click").
		State("!!!").
		Final("a;b%%c:d-->e<f>g").
		Transition("__start", "ev;%%\":--><>", "end").
		Transition("end", "e1", "state").
		Transition("state", "e2", "note").
		Transition("note", "e3", "direction").
		Transition("direction", "e4", "class").
		Transition("class", "e5", "classDef").
		Transition("classDef", "e6", "style").
		Transition("style", "e7", "click").
		Transition("click", "e8", "!!!").
		Transition("!!!", "e9", "a;b%%c:d-->e<f>g").
		Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	mermaid := m.Mermaid()
	for _, want := range []string{
		`state "!!!" as s_state`,
		`state "end" as s_end`,
		`state "state" as s_state_2`,
		`state "note" as s_note`,
		`state "direction" as s_direction`,
		`state "class" as s_class`,
		`state "classDef" as s_classDef`,
		`state "style" as s_style`,
		`state "click" as s_click`,
		`ev&#59;&#37;&#37;&quot;&#58;--&#62;&lt;&gt;`,
		`state "a&#59;b&#37;&#37;c&#58;d--&#62;e&lt;f&gt;g" as`,
	} {
		if !strings.Contains(mermaid, want) {
			t.Fatalf("Mermaid output missing %q:\n%s", want, mermaid)
		}
	}

	dot := m.DOT()
	if !strings.Contains(dot, "__start_2 [shape=point, width=0.15];") {
		t.Fatalf("expected DOT start node collision avoided with __start_2:\n%s", dot)
	}
	if !strings.Contains(dot, `__start_2 -> "__start";`) {
		t.Fatalf("expected DOT edge from __start_2 to __start state:\n%s", dot)
	}
}
