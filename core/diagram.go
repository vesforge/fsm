package core

import (
	"fmt"
	"sort"
	"strings"
)

type diagramEdge struct {
	fromName     string
	eventName    string
	toName       string
	guardSummary string
}

// Mermaid renders the machine as a deterministic Mermaid stateDiagram-v2 definition.
func (m *Machine[S, E, C]) Mermaid() string {
	var b strings.Builder

	stateIDs := make(map[string]string, len(m.sortedStates))
	usedIDs := make(map[string]bool, len(m.sortedStates))
	stateNames := make([]string, 0, len(m.sortedStates))

	for _, st := range m.sortedStates {
		name := m.stateNames[st]
		stateNames = append(stateNames, name)
		if isMermaidIdent(name) {
			stateIDs[name] = name
			usedIDs[name] = true
		}
	}

	var aliases []string
	for _, name := range stateNames {
		if _, ok := stateIDs[name]; ok {
			continue
		}
		base := sanitizeMermaidID(name)
		candidate := base
		suffix := 2
		for usedIDs[candidate] {
			candidate = fmt.Sprintf("%s_%d", base, suffix)
			suffix++
		}
		usedIDs[candidate] = true
		stateIDs[name] = candidate
		aliases = append(aliases, name)
	}

	b.WriteString("stateDiagram-v2\n")
	b.WriteString("    [*] --> ")
	b.WriteString(stateIDs[m.stateNames[m.initial]])
	b.WriteByte('\n')

	for _, name := range aliases {
		b.WriteString("    state \"")
		b.WriteString(escapeMermaidAlias(name))
		b.WriteString("\" as ")
		b.WriteString(stateIDs[name])
		b.WriteByte('\n')
	}

	edges := m.sortedEdges()
	for _, e := range edges {
		b.WriteString("    ")
		b.WriteString(stateIDs[e.fromName])
		b.WriteString(" --> ")
		b.WriteString(stateIDs[e.toName])
		b.WriteString(" : ")
		b.WriteString(escapeMermaidLabel(e.label()))
		b.WriteByte('\n')
	}

	for _, st := range m.sortedStates {
		if spec := m.states[st]; spec != nil && spec.isFinal {
			b.WriteString("    ")
			b.WriteString(stateIDs[m.stateNames[st]])
			b.WriteString(" --> [*]\n")
		}
	}

	return b.String()
}

// DOT renders the machine as a deterministic Graphviz digraph definition.
func (m *Machine[S, E, C]) DOT() string {
	var b strings.Builder

	startNode := "__start"
	for suffix := 2; ; suffix++ {
		if _, exists := m.nameToState[startNode]; !exists {
			break
		}
		startNode = fmt.Sprintf("__start_%d", suffix)
	}

	b.WriteString("digraph fsm {\n")
	b.WriteString("  rankdir=LR;\n")
	b.WriteString("  ")
	b.WriteString(startNode)
	b.WriteString(" [shape=point, width=0.15];\n")
	b.WriteString("  ")
	b.WriteString(startNode)
	b.WriteString(" -> \"")
	b.WriteString(escapeDiagramText(m.stateNames[m.initial]))
	b.WriteString("\";\n")

	for _, st := range m.sortedStates {
		name := escapeDiagramText(m.stateNames[st])
		if spec := m.states[st]; spec != nil && spec.isFinal {
			b.WriteString("  \"")
			b.WriteString(name)
			b.WriteString("\" [shape=doublecircle];\n")
		} else {
			b.WriteString("  \"")
			b.WriteString(name)
			b.WriteString("\" [shape=box, style=rounded];\n")
		}
	}

	edges := m.sortedEdges()
	for _, e := range edges {
		b.WriteString("  \"")
		b.WriteString(escapeDiagramText(e.fromName))
		b.WriteString("\" -> \"")
		b.WriteString(escapeDiagramText(e.toName))
		b.WriteString("\" [label=\"")
		b.WriteString(escapeDiagramText(e.label()))
		b.WriteString("\"];\n")
	}

	b.WriteString("}\n")
	return b.String()
}

func (m *Machine[S, E, C]) sortedEdges() []diagramEdge {
	edges := make([]diagramEdge, 0, len(m.transitions))
	for _, tr := range m.transitions {
		var guardSummary string
		if len(tr.guards) > 0 {
			parts := make([]string, len(tr.guards))
			for i, g := range tr.guards {
				if g.name == "" {
					parts[i] = "guard"
				} else {
					parts[i] = g.name
				}
			}
			guardSummary = strings.Join(parts, " && ")
		}
		edges = append(edges, diagramEdge{
			fromName:     m.stateNames[tr.from],
			eventName:    m.eventNames[tr.event],
			toName:       m.stateNames[tr.to],
			guardSummary: guardSummary,
		})
	}

	sort.Slice(edges, func(i, j int) bool {
		if edges[i].fromName != edges[j].fromName {
			return edges[i].fromName < edges[j].fromName
		}
		if edges[i].eventName != edges[j].eventName {
			return edges[i].eventName < edges[j].eventName
		}
		if edges[i].toName != edges[j].toName {
			return edges[i].toName < edges[j].toName
		}
		return edges[i].guardSummary < edges[j].guardSummary
	})
	return edges
}

func (e diagramEdge) label() string {
	if e.guardSummary == "" {
		return e.eventName
	}
	return e.eventName + " [" + e.guardSummary + "]"
}

var mermaidReserved = map[string]bool{
	"end":       true,
	"state":     true,
	"note":      true,
	"direction": true,
	"class":     true,
	"classdef":  true,
	"style":     true,
	"click":     true,
	"as":        true,
	"fork":      true,
	"join":      true,
	"choice":    true,
	"acctitle":  true,
	"accdescr":  true,
	"left":      true,
	"right":     true,
	"of":        true,
}

func isMermaidIdent(s string) bool {
	if s == "" || mermaidReserved[strings.ToLower(s)] {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		isAlpha := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isAlpha {
			return false
		}
		if !isAlpha && !isDigit {
			return false
		}
	}
	return true
}

func sanitizeMermaidID(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastUnderscore := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		isAlpha := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')
		isDigit := ch >= '0' && ch <= '9'
		if isAlpha || isDigit || ch == '_' {
			if b.Len() == 0 && isDigit {
				b.WriteString("s_")
			}
			b.WriteByte(ch)
			lastUnderscore = ch == '_'
			continue
		}
		if !lastUnderscore {
			b.WriteByte('_')
			lastUnderscore = true
		}
	}
	out := strings.Trim(b.String(), "_")
	if out == "" {
		return "s_state"
	}
	if mermaidReserved[strings.ToLower(out)] {
		return "s_" + out
	}
	if out[0] >= '0' && out[0] <= '9' {
		return "s_" + out
	}
	return out
}

func stripDiagramControlChars(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == '\n', r == '\r', r == '\t':
			return r
		case r < 0x20, r == 0x7f, r >= 0x80 && r <= 0x9f, r == 0x2028, r == 0x2029:
			return ' '
		default:
			return r
		}
	}, s)
}

func escapeDiagramText(s string) string {
	replacer := strings.NewReplacer(
		`\`, `\\`,
		`"`, `\"`,
		"\n", `\n`,
		"\r", `\r`,
		"\t", `\t`,
	)
	return replacer.Replace(stripDiagramControlChars(s))
}

func escapeMermaidAlias(s string) string {
	replacer := strings.NewReplacer(
		"&", "&amp;",
		`\`, `\\`,
		`"`, `&quot;`,
		"\n", `\n`,
		"\r", `\r`,
		"\t", `\t`,
		"-->", `--&#62;`,
		"%%", `&#37;&#37;`,
		";", `&#59;`,
		":", `&#58;`,
		"<", `&lt;`,
		">", `&gt;`,
	)
	return replacer.Replace(stripDiagramControlChars(s))
}

func escapeMermaidLabel(s string) string {
	replacer := strings.NewReplacer(
		"&", "&amp;",
		"\r\n", " ",
		"\n", " ",
		"\r", " ",
		"\t", " ",
		"-->", `--&#62;`,
		"%%", `&#37;&#37;`,
		";", `&#59;`,
		`"`, `&quot;`,
		":", `&#58;`,
		"<", `&lt;`,
		">", `&gt;`,
	)
	return replacer.Replace(stripDiagramControlChars(s))
}
