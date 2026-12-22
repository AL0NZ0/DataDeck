package main

import (
	"context"
	"strings"
)

// probeVersion reads the server version with a cheap, read-only statement.
// It is best effort: a restricted account may be denied, and callers treat an
// empty result as "unknown" rather than as a connection failure.
func probeVersion(ctx context.Context, s *source) string {
	if s == nil {
		return ""
	}
	probe, cancel := context.WithTimeout(ctx, 3*1e9)
	defer cancel()
	var raw string
	switch s.Info.Kind {
	case "mysql":
		if err := s.db.QueryRowContext(probe, "SELECT VERSION()").Scan(&raw); err != nil {
			return ""
		}
	case "postgres":
		// server_version is stored as a text GUC and needs no special privilege.
		if err := s.db.QueryRowContext(probe, "SHOW server_version").Scan(&raw); err != nil {
			return ""
		}
	case "redis":
		if s.cache == nil {
			return ""
		}
		info, err := s.cache.Info(probe, "server").Result()
		if err != nil {
			return ""
		}
		for _, line := range strings.Split(info, "\n") {
			if v, ok := strings.CutPrefix(strings.TrimSpace(line), "redis_version:"); ok {
				return "Redis " + strings.TrimSpace(v)
			}
		}
		return ""
	case "sqlite":
		if err := s.db.QueryRowContext(probe, "SELECT sqlite_version()").Scan(&raw); err != nil {
			return ""
		}
		return "SQLite " + raw
	default:
		return ""
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	switch s.Info.Kind {
	case "mysql":
		return "MySQL " + raw
	case "postgres":
		return "PostgreSQL " + raw
	}
	return raw
}
