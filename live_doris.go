package main

import (
	"context"
	"database/sql"
	"sort"
	"strconv"
	"strings"
)

// Read only the fixed SHOW FULL PROCESSLIST projection. The sampler never
// scans user tables and never persists raw SQL; Info is shaped by liveSQL
// before leaving the host. Doris only lists connections of the current FE and
// the accounts the caller is allowed to see, so counts can be a lower bound.
func sampleDoris(ctx context.Context, src *source, r *liveSnapshot) {
	procs, err := dorisProcesses(ctx, src.db)
	if err != nil {
		dorisIssue(r, "metrics", "无法读取 SelectDB / Doris 连接状态，请检查 SHOW FULL PROCESSLIST 权限")
		dorisIssue(r, "sessions", "无法读取 SelectDB / Doris 会话列表，请检查权限和采集超时")
		return
	}
	var active, slow float64
	for _, p := range procs {
		if !strings.EqualFold(p["command"], "Query") {
			continue
		}
		active++
		if dorisSeconds(p["time"]) >= 5 {
			slow++
		}
	}
	r.Values["connections"] = float64(len(procs))
	r.Values["active"] = active
	r.Values["slowActive"] = slow
	// qe_max_connection is an FE config, readable through ADMIN SHOW FRONTEND
	// CONFIG. It is optional: without ADMIN privilege usage stays unavailable
	// instead of being guessed from the visible connection count.
	if n := dorisMaxConnections(ctx, src.db); n > 0 {
		r.Values["maxConnections"] = float64(n)
	}
	if r.mode != sampleInteractive {
		return
	}
	sort.SliceStable(procs, func(i, j int) bool {
		a, b := dorisSeconds(procs[i]["time"]), dorisSeconds(procs[j]["time"])
		if a != b {
			return a > b
		}
		return procs[i]["id"] < procs[j]["id"]
	})
	for _, p := range procs {
		if len(r.Sessions) == 100 {
			dorisIssue(r, "sessions", "仅展示持续时间最长的 100 个连接")
			break
		}
		state := p["command"]
		if state == "" {
			state = "UNKNOWN"
		}
		r.Sessions = append(r.Sessions, liveSession{
			ID: p["id"], State: state, Wait: p["user"], Seconds: dorisSeconds(p["time"]), SQL: p["info"],
		})
	}
}

// dorisMaxConnections reads the FE connection ceiling. Non-admin accounts
// cannot run the ADMIN command, so failures are silent and only omit usage.
func dorisMaxConnections(ctx context.Context, db *sql.DB) uint64 {
	rows, err := dorisQuery(ctx, db, "ADMIN SHOW FRONTEND CONFIG LIKE '%qe_max_connection%'")
	if err != nil {
		return 0
	}
	for _, row := range rows {
		if row["key"] != "qe_max_connection" {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSpace(row["value"]), 10, 64)
		if err == nil && n > 0 {
			return n
		}
	}
	return 0
}

// dorisProcesses runs CONNECTION_ID() and SHOW FULL PROCESSLIST on the same
// physical connection so the sampler's own session can be excluded exactly.
// Doris 3.0 added CurrentConnected/FE/CloudCluster columns; fields are mapped
// by name as older versions expose only the MySQL-style columns.
func dorisProcesses(ctx context.Context, db *sql.DB) ([]dorisRow, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var self string
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&self); err != nil {
		return nil, err
	}
	rows, err := dorisQuery(ctx, conn, "SHOW FULL PROCESSLIST")
	if err != nil {
		return nil, err
	}
	out := make([]dorisRow, 0, len(rows))
	for _, row := range rows {
		if strings.TrimSpace(row["id"]) == strings.TrimSpace(self) {
			continue
		}
		out = append(out, row)
	}
	return out, nil
}

type dorisRow map[string]string

type sqlQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// dorisQuery converts fixed metadata result rows into lowercase-name maps.
// It is only used for small SHOW/CONFIG projections with known schemas.
func dorisQuery(ctx context.Context, q sqlQueryer, stmt string) ([]dorisRow, error) {
	rows, err := q.QueryContext(ctx, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	out := []dorisRow{}
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range vals {
			dest[i] = &vals[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		row := make(dorisRow, len(cols))
		for i, c := range cols {
			if vals[i].Valid {
				row[strings.ToLower(c)] = vals[i].String
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func dorisSeconds(raw string) float64 {
	n, _ := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	return n
}

func dorisIssue(r *liveSnapshot, section, message string) {
	if r.Issues[section] != "" {
		r.Issues[section] += "；" + message
		return
	}
	r.Issues[section] = message
}
