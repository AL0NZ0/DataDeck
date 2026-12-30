package main

import (
	"context"
	"database/sql"
	"errors"
	"math"
)

// Read only fixed metadata projections from ClickHouse system tables. The
// sampler never scans query_log or user tables, so query texts, literals and
// result rows stay on the server. Every query uses dd_live_ aliases, and the
// process queries exclude the sampler's own query_id.
func sampleClickHouse(ctx context.Context, src *source, r *liveSnapshot) {
	db := src.db

	// uptime() and serverUUID() let the shared rate code tell a server restart
	// apart from a counter reset, the same way the other SQL samplers do.
	var uptime uint64
	var epoch string
	if err := db.QueryRowContext(ctx, `SELECT toUInt64(uptime()) AS dd_live_uptime, toString(serverUUID()) AS dd_live_epoch`).Scan(&uptime, &epoch); err != nil {
		clickHouseIssue(r, "metrics", "无法读取 ClickHouse 运行时长和实例标识，请检查 system 表读取权限")
	} else {
		r.Uptime = uptime
		r.Epoch = epoch
	}

	// system.metrics holds current gauges. Sum both connection pools so native
	// and HTTP clients are counted, and keep memory in bytes for the shared
	// alert conversion.
	rows, err := db.QueryContext(ctx, `SELECT metric AS dd_live_metric, value AS dd_live_value FROM system.metrics
		WHERE metric IN ('TCPConnection','HTTPConnection','MemoryTracking')`)
	if err != nil {
		clickHouseIssue(r, "metrics", "无法读取 ClickHouse 连接与内存指标，请检查 system.metrics 读取权限")
	} else {
		gauges := map[string]int64{}
		failed := false
		for rows.Next() {
			var name string
			var value int64
			if rows.Scan(&name, &value) != nil {
				failed = true
				break
			}
			if _, duplicate := gauges[name]; duplicate {
				// A repeated gauge cannot be treated as an authoritative total.
				value = -1
			}
			gauges[name] = value
		}
		if rows.Err() != nil {
			failed = true
		}
		rows.Close()
		tcp, hasTCP := gauges["TCPConnection"]
		http, hasHTTP := gauges["HTTPConnection"]
		// Missing is distinct from zero: a partial count could clear a
		// firing connection or utilization alert.
		validConnections := !failed && hasTCP && hasHTTP && tcp >= 0 && http >= 0 && tcp <= math.MaxInt64-http
		if validConnections {
			r.Values["connections"] = float64(tcp + http)
		}
		memory, hasMemory := gauges["MemoryTracking"]
		validMemory := !failed && hasMemory && memory >= 0
		if validMemory {
			r.Values["memory"] = float64(memory)
		}
		if !validConnections || !validMemory {
			clickHouseIssue(r, "metrics", "部分 ClickHouse 连接与内存指标不可用，请检查 system.metrics 读取权限和采集超时")
		}
	}

	// Query is a cumulative counter since server start; the shared rate code
	// differences it into the qps level used by alerts and history.
	var queries uint64
	if err := db.QueryRowContext(ctx, `SELECT value AS dd_live_queries FROM system.events WHERE event = 'Query'`).Scan(&queries); err != nil {
		clickHouseIssue(r, "metrics", "无法读取 ClickHouse 累计查询数，请检查 system.events 读取权限")
	} else {
		r.Counters["qps"] = queries
	}

	// max_connections is optional: a zero or missing setting means no
	// meaningful denominator, so usage stays unavailable instead of guessing.
	var maxConnections uint64
	if err := db.QueryRowContext(ctx, `SELECT toUInt64OrZero(value) AS dd_live_max_connections FROM system.server_settings WHERE name = 'max_connections' LIMIT 1`).Scan(&maxConnections); err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			clickHouseIssue(r, "metrics", "无法读取 ClickHouse max_connections 设置，连接占用百分比不可用")
		}
	} else if maxConnections > 0 {
		r.Values["maxConnections"] = float64(maxConnections)
	}

	var active, slowActive uint64
	if err := db.QueryRowContext(ctx, `SELECT count() AS dd_live_active, countIf(elapsed >= 5) AS dd_live_slow
		FROM system.processes WHERE query_id != queryID()`).Scan(&active, &slowActive); err != nil {
		clickHouseIssue(r, "metrics", "无法读取 ClickHouse 运行中查询，请检查 system.processes 读取权限")
	} else {
		r.Values["active"] = float64(active)
		r.Values["slowActive"] = float64(slowActive)
	}

	var parts, mutations uint64
	if err := db.QueryRowContext(ctx, `SELECT
		(SELECT count() FROM system.parts WHERE active AND database = currentDatabase()) AS dd_live_parts,
		(SELECT count() FROM system.mutations WHERE NOT is_done AND database = currentDatabase()) AS dd_live_mutations`).Scan(&parts, &mutations); err != nil {
		clickHouseIssue(r, "metrics", "无法读取 ClickHouse 活跃 Parts 或未完成 Mutation，请检查 system 表读取权限")
	} else {
		r.Values["parts"] = float64(parts)
		r.Values["mutations"] = float64(mutations)
	}

	if r.mode != sampleInteractive {
		return
	}
	rows, err = db.QueryContext(ctx, `SELECT query_id AS dd_live_id, user AS dd_live_user,
		elapsed AS dd_live_seconds, left(query, 2048) AS dd_live_query
		FROM system.processes WHERE query_id != queryID()
		ORDER BY elapsed DESC, query_id LIMIT 101`)
	if err != nil {
		clickHouseIssue(r, "sessions", "无法读取 ClickHouse 会话列表，请检查 system.processes 读取权限")
		return
	}
	defer rows.Close()
	for rows.Next() {
		if len(r.Sessions) == 100 {
			clickHouseIssue(r, "sessions", "仅展示运行时间最长的 100 个查询")
			break
		}
		var s liveSession
		var user string
		if rows.Scan(&s.ID, &user, &s.Seconds, &s.SQL) != nil {
			clickHouseIssue(r, "sessions", "会话详情采集中断，请检查权限或采集超时")
			return
		}
		s.State = "运行中"
		s.Wait = user
		r.Sessions = append(r.Sessions, s)
	}
	if rows.Err() != nil {
		clickHouseIssue(r, "sessions", "会话详情采集中断，请检查权限或采集超时")
	}
}

// clickHouseIssue appends to an issue section so one failed optional query
// never hides another section's diagnostics or fails the whole sample.
func clickHouseIssue(r *liveSnapshot, section, message string) {
	if r.Issues[section] != "" {
		r.Issues[section] += "；" + message
		return
	}
	r.Issues[section] = message
}
