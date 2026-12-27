package main

import (
	"cmp"
	"context"
	"database/sql"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	dorisProcessIssue  = "无法读取完整的 SHOW FULL PROCESSLIST，请检查权限和采集超时"
	dorisCommandIssue  = "部分会话缺少 Command，无法统计运行中查询"
	dorisDurationIssue = "部分查询缺少有效的 Time，无法统计慢查询和长查询"
)

// The visible connections are local to the current FE and account. Missing
// timing data invalidates duration counts, not the known number of queries.
type dorisSample struct {
	connections, active, slow, long *int64
	capacity                        int64
	sessions                        []liveSession
	skipped, truncated              bool
}

func collectDorisSample(ctx context.Context, db *sql.DB, interactive bool) dorisSample {
	s := dorisProcesses(ctx, db, interactive)
	if s.connections == nil {
		return s
	}
	// Optional ADMIN privilege. A missing limit must not hide the counts.
	rows, err := dorisQuery(ctx, db, "ADMIN SHOW FRONTEND CONFIG LIKE '%qe_max_connection%'", "key", "value")
	if err == nil {
		for _, row := range rows {
			if row["key"] == "qe_max_connection" {
				if n, err := strconv.ParseInt(strings.TrimSpace(row["value"]), 10, 64); err == nil && n > 0 {
					s.capacity = n
				}
				break
			}
		}
	}
	return s
}

// CONNECTION_ID and SHOW must share the same physical connection so the
// sampler can exclude itself. Release it before requesting the FE settings.
func dorisProcesses(ctx context.Context, db *sql.DB, interactive bool) dorisSample {
	q, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	conn, err := db.Conn(q)
	if err != nil {
		return dorisSample{}
	}
	defer conn.Close()
	var self string
	if err := conn.QueryRowContext(q, "SELECT CONNECTION_ID()").Scan(&self); err != nil {
		return dorisSample{}
	}
	fields := []string{"id", "command", "time"}
	if interactive {
		fields = append(fields, "user", "info")
	}
	rows, err := dorisQuery(q, conn, "SHOW FULL PROCESSLIST", fields...)
	if err != nil {
		return dorisSample{}
	}
	return summarizeDorisProcesses(self, rows, interactive)
}

func summarizeDorisProcesses(self string, rows []dorisRow, interactive bool) dorisSample {
	self = strings.TrimSpace(self)
	if self == "" {
		return dorisSample{}
	}
	var s dorisSample
	var connections, active, slow, long int64
	commandsOK, timesOK := true, true
	var sessions []liveSession
	for _, row := range rows {
		id := strings.TrimSpace(row["id"])
		if id == "" {
			return dorisSample{}
		}
		if id == self {
			continue
		}
		connections++
		command := strings.TrimSpace(row["command"])
		if command == "" {
			commandsOK = false
			command = "UNKNOWN"
		}
		query := strings.EqualFold(command, "Query")
		if query {
			active++
		}
		if !query && !interactive {
			continue
		}
		seconds, err := strconv.ParseFloat(strings.TrimSpace(row["time"]), 64)
		if err != nil || seconds < 0 || math.IsInf(seconds, 0) || math.IsNaN(seconds) {
			if query {
				timesOK = false
			}
			s.skipped = true
			continue
		}
		if query && seconds >= 5 {
			slow++
		}
		if query && seconds >= 60 {
			long++
		}
		if interactive {
			sessions = append(sessions, liveSession{
				ID: id, State: command, Wait: row["user"], Seconds: seconds, SQL: row["info"],
			})
		}
	}
	s.connections = &connections
	if commandsOK {
		s.active = &active
		if timesOK {
			s.slow, s.long = &slow, &long
		}
	}
	if interactive {
		slices.SortStableFunc(sessions, func(a, b liveSession) int {
			return cmp.Or(cmp.Compare(b.Seconds, a.Seconds), cmp.Compare(a.ID, b.ID))
		})
		s.truncated = len(sessions) > 100
		for _, session := range sessions[:min(100, len(sessions))] {
			session.SQL = liveSQL("doris", session.SQL)
			s.sessions = append(s.sessions, session)
		}
	}
	return s
}

type dorisRow map[string]string

type sqlQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// Doris versions use different column orders. Retain only requested columns,
// so background samples do not copy query text, user or host information.
func dorisQuery(ctx context.Context, q sqlQueryer, stmt string, fields ...string) ([]dorisRow, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	rows, err := q.QueryContext(ctx, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	vals := make([]sql.RawBytes, len(cols))
	dest := make([]any, len(cols))
	var selected []int
	for i, c := range cols {
		dest[i] = &vals[i]
		cols[i] = strings.ToLower(c)
		if slices.Contains(fields, cols[i]) {
			selected = append(selected, i)
		}
	}
	var out []dorisRow
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		row := make(dorisRow, len(selected))
		for _, i := range selected {
			if vals[i] != nil {
				row[cols[i]] = string(vals[i])
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, ctx.Err()
}
