package main

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

const liveSQLLimit = 256

var (
	liveWord      = regexp.MustCompile(`^[A-Za-z_][A-Za-z_0-9]*`)
	liveName      = regexp.MustCompile(`^[A-Za-z_]{1,48}$`)
	liveSensitive = regexp.MustCompile(`(?i)pass(word|wd)?|pwd|token|secret|credential|api_?key|access_?key|private_?key|auth|identified|bearer|conninfo`)
	liveDollar    = regexp.MustCompile(`^\$([A-Za-z_][A-Za-z_0-9]*)?\$`)
	liveNumber    = regexp.MustCompile(`^([0-9]|\.[0-9])([eE][+-]|[A-Za-z0-9_.])*`)
)

// Never return a caller-supplied first word as a command label.
func liveCommand(raw string) string {
	s, ok := liveSkip("", raw)
	if !ok {
		return "OTHER"
	}
	word := liveWord.FindString(s)
	if len(word) > 16 {
		return "OTHER"
	}
	cmd := strings.ToUpper(word)
	switch cmd {
	case "SELECT", "UPDATE", "INSERT", "DELETE", "REPLACE", "MERGE", "VALUES", "WITH",
		"CREATE", "ALTER", "DROP", "TRUNCATE", "COPY", "CALL", "DO", "SET", "SHOW",
		"GRANT", "REVOKE", "BEGIN", "START", "COMMIT", "ROLLBACK", "END", "EXPLAIN",
		"DESCRIBE", "DESC", "PREPARE", "EXECUTE", "LOCK", "UNLOCK", "VACUUM", "ANALYZE", "PRAGMA":
		return strings.Clone(cmd)
	}
	return "OTHER"
}

// Return false for ambiguous comments. In particular, PostgreSQL can nest
// block comments and MySQL can execute the contents of special comments.
func liveSkip(kind, s string) (string, bool) {
	for {
		s = strings.TrimLeft(s, " \r\t\n\f\v")
		switch {
		case strings.HasPrefix(s, "/*"):
			end := strings.Index(s[2:], "*/")
			if end < 0 || strings.Contains(s[2:3+end], "/*") || strings.HasPrefix(s, "/*!") ||
				strings.HasPrefix(s, "/*M!") || strings.HasPrefix(s, "/*+") {
				return "", false
			}
			s = s[end+4:]
		case strings.HasPrefix(s, "--"), kind != "postgres" && strings.HasPrefix(s, "#"):
			if (kind == "mysql" || kind == "doris") && strings.HasPrefix(s, "--") && len(s) > 2 && s[2] > ' ' {
				return "", false
			}
			line, rest, _ := strings.Cut(s, "\n")
			if strings.ContainsRune(strings.TrimSuffix(line, "\r"), '\r') {
				return "", false
			}
			s = rest
		default:
			return s, true
		}
	}
}

// Display-only shape for common DML. Only simple identifiers and a small
// set of operators survive. Never log or return a raw token on parse failure.
func liveSQL(kind, raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	cmd := liveCommand(raw)
	switch cmd {
	case "SELECT", "UPDATE", "INSERT", "DELETE", "REPLACE", "MERGE", "VALUES", "WITH":
	default:
		return cmd
	}
	if (kind != "mysql" && kind != "postgres" && kind != "clickhouse" && kind != "doris") || len(raw) > 8192 || !utf8.ValidString(raw) || strings.IndexByte(raw, 0) >= 0 {
		return cmd
	}
	s, ok := liveSkip(kind, raw)
	if !ok || !strings.EqualFold(liveWord.FindString(s), cmd) {
		return cmd
	}
	var out strings.Builder
	out.WriteString(cmd)
	s = s[len(cmd):]
	prev := cmd
	for {
		s, ok = liveSkip(kind, s)
		if !ok {
			return cmd
		}
		if s == "" {
			break
		}
		if s[0] == ';' {
			if rest, ok := liveSkip(kind, s[1:]); !ok || rest != "" {
				return cmd
			}
			break
		}
		token, n := liveToken(kind, s)
		if n == 0 {
			return cmd
		}
		s = s[n:]
		if token != "," && token != ")" && token != "." && token != "::" && prev != "(" && prev != "." && prev != "::" {
			out.WriteByte(' ')
		}
		out.WriteString(token)
		prev = token
	}
	// All surviving tokens are ASCII.
	if out.Len() > liveSQLLimit {
		return out.String()[:liveSQLLimit-3] + "..."
	}
	return out.String()
}

// A length of zero asks the caller to discard the entire shape.
func liveToken(kind, s string) (string, int) {
	switch s[0] {
	case '\'', '"', '`':
		return liveQuoted(kind, s)
	case '$':
		if kind != "postgres" {
			return "", 0
		}
		if tag := liveDollar.FindString(s); tag != "" {
			end := strings.Index(s[len(tag):], tag)
			if end < 0 {
				return "", 0
			}
			return "?", end + 2*len(tag)
		}
		if n := liveNumber.FindString(s[1:]); n != "" {
			return "?", 1 + len(n)
		}
		return "", 0
	}
	if word := liveWord.FindString(s); word != "" {
		if len(s) > len(word) && s[len(word)] == '$' || liveSensitive.MatchString(word) {
			return "", 0
		}
		switch strings.ToUpper(word) {
		case "NULL", "TRUE", "FALSE", "UNKNOWN":
			return "?", len(word)
		}
		if !liveName.MatchString(word) {
			return "?", len(word)
		}
		return word, len(word)
	}
	if n := liveNumber.FindString(s); n != "" {
		return "?", len(n)
	}
	for _, op := range []string{"<=>", "->>", "->", "::", "<=", ">=", "<>", "!=", "||", "&&", "<<", ">>", "..."} {
		if strings.HasPrefix(s, op) {
			return op, len(op)
		}
	}
	if strings.IndexByte("(),.*+-/%=<>!|&~^?", s[0]) >= 0 {
		return s[:1], 1
	}
	return "", 0
}

func liveQuoted(kind, s string) (string, int) {
	q := s[0]
	if q == '`' && kind != "mysql" && kind != "clickhouse" && kind != "doris" {
		return "", 0
	}
	for i := 1; i < len(s); i++ {
		if s[i] == '\\' {
			// The connection's escaping rules are unknown to the sampler.
			return "", 0
		}
		if s[i] != q {
			continue
		}
		if i+1 < len(s) && s[i+1] == q {
			i++
			continue
		}
		if q == '`' || q == '"' && (kind == "postgres" || kind == "clickhouse") {
			name := s[1:i]
			if liveSensitive.MatchString(name) {
				return "", 0
			}
			if liveName.MatchString(name) {
				return name, i + 1
			}
		}
		return "?", i + 1
	}
	return "", 0
}
