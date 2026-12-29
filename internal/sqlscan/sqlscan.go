// Package sqlscan tokenizes SQL migration text into code, literal and comment
// segments so statement splitting and identifier rewriting never touch quoted
// strings or comments.
package sqlscan

import "strings"

// Dialect selects lexical rules.
type Dialect int

const (
	// Postgres enables E'' strings, dollar quoting and nested block comments.
	Postgres Dialect = iota
	// MySQL enables backslash escapes, backtick identifiers and # comments.
	MySQL
)

// Kind classifies a Segment.
type Kind int

const (
	// Code is plain SQL text.
	Code Kind = iota
	// Literal is a quoted string, quoted identifier or dollar-quoted body.
	Literal
	// Comment is a line or block comment.
	Comment
)

// Segment is a contiguous slice of the input with one Kind.
type Segment struct {
	Kind Kind
	Text string
}

func isIdentByte(c byte) bool {
	return c == '_' || c == '$' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}

// Scan tokenizes sqlText. Concatenating all segment texts reproduces the input.
func Scan(sqlText string, d Dialect) []Segment {
	var segs []Segment
	n := len(sqlText)
	codeStart := 0
	emit := func(kind Kind, from, to int) {
		if codeStart < from {
			segs = append(segs, Segment{Code, sqlText[codeStart:from]})
		}
		segs = append(segs, Segment{kind, sqlText[from:to]})
		codeStart = to
	}
	quoted := func(i int, q byte, backslash bool) int {
		i++
		for i < n {
			c := sqlText[i]
			if backslash && c == '\\' {
				i += 2
				continue
			}
			if c == q {
				i++
				if i < n && sqlText[i] == q {
					i++
					continue
				}
				return i
			}
			i++
		}
		return n
	}

	for i := 0; i < n; {
		ch := sqlText[i]
		switch {
		case ch == '-' && i+1 < n && sqlText[i+1] == '-' &&
			(d == Postgres || i+2 >= n || sqlText[i+2] == ' ' || sqlText[i+2] == '\t' || sqlText[i+2] == '\n' || sqlText[i+2] == '\r' || sqlText[i+2] < 0x20):
			j := i + 2
			for j < n && sqlText[j] != '\n' {
				j++
			}
			emit(Comment, i, j)
			i = j
		case ch == '#' && d == MySQL:
			j := i + 1
			for j < n && sqlText[j] != '\n' {
				j++
			}
			emit(Comment, i, j)
			i = j
		case ch == '/' && i+1 < n && sqlText[i+1] == '*':
			j := i + 2
			depth := 1
			for j < n && depth > 0 {
				switch {
				case d == Postgres && sqlText[j] == '/' && j+1 < n && sqlText[j+1] == '*':
					depth++
					j += 2
				case sqlText[j] == '*' && j+1 < n && sqlText[j+1] == '/':
					depth--
					j += 2
				default:
					j++
				}
			}
			emit(Comment, i, j)
			i = j
		case ch == '\'':
			backslash := d == MySQL
			if d == Postgres && i > 0 && (sqlText[i-1] == 'E' || sqlText[i-1] == 'e') && (i == 1 || !isIdentByte(sqlText[i-2])) {
				backslash = true
			}
			j := quoted(i, '\'', backslash)
			emit(Literal, i, j)
			i = j
		case ch == '"':
			j := quoted(i, '"', d == MySQL)
			emit(Literal, i, j)
			i = j
		case ch == '`' && d == MySQL:
			j := quoted(i, '`', false)
			emit(Literal, i, j)
			i = j
		case ch == '$' && d == Postgres && (i == 0 || !isIdentByte(sqlText[i-1])):
			if tag, ok := dollarTag(sqlText[i:]); ok {
				j := i + len(tag)
				if end := strings.Index(sqlText[j:], tag); end >= 0 {
					j += end + len(tag)
				} else {
					j = n
				}
				emit(Literal, i, j)
				i = j
			} else {
				i++
			}
		default:
			i++
		}
	}
	if codeStart < n {
		segs = append(segs, Segment{Code, sqlText[codeStart:]})
	}
	return segs
}

func dollarTag(s string) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	for i := 1; i < len(s); i++ {
		ch := s[i]
		if ch == '$' {
			return s[:i+1], true
		}
		isAlpha := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' || ch >= 0x80
		isDigit := ch >= '0' && ch <= '9'
		if i == 1 && !isAlpha {
			return "", false
		}
		if !isAlpha && !isDigit {
			return "", false
		}
	}
	return "", false
}

// Split splits sqlText into statements on top-level semicolons, skipping
// comment-only and empty statements.
func Split(sqlText string, d Dialect) []string {
	var (
		stmts   []string
		buf     strings.Builder
		hasCode bool
	)
	flush := func() {
		if hasCode {
			if s := strings.TrimSpace(buf.String()); s != "" {
				stmts = append(stmts, s)
			}
		}
		buf.Reset()
		hasCode = false
	}
	for _, seg := range Scan(sqlText, d) {
		switch seg.Kind {
		case Comment:
			buf.WriteString(seg.Text)
		case Literal:
			hasCode = true
			buf.WriteString(seg.Text)
		default:
			for i := 0; i < len(seg.Text); i++ {
				ch := seg.Text[i]
				if ch == ';' {
					flush()
					continue
				}
				if ch != ' ' && ch != '\t' && ch != '\r' && ch != '\n' {
					hasCode = true
				}
				buf.WriteByte(ch)
			}
		}
	}
	flush()
	return stmts
}

// Rewrite applies fn to every Code segment, leaving literals and comments untouched.
func Rewrite(sqlText string, d Dialect, fn func(code string) string) string {
	var b strings.Builder
	b.Grow(len(sqlText))
	for _, seg := range Scan(sqlText, d) {
		if seg.Kind == Code {
			b.WriteString(fn(seg.Text))
		} else {
			b.WriteString(seg.Text)
		}
	}
	return b.String()
}
