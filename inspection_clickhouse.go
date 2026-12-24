package main

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
)

// Fixed metadata projections for ClickHouse. The inspector never scans
// query_log or user tables. ClickHouse has no row locks or transactions, so
// those MySQL/PostgreSQL checks are replaced by running-query, mutation,
// replication and disk checks from system tables.
func (r *inspectionReport) inspectCH(ctx context.Context, db *sql.DB) {
	// Running queries against the server-side concurrency limit. The current
	// inspection query is excluded through queryID().
	var used, capacity int64
	if inspectRow(ctx, db, `SELECT (SELECT count() FROM system.processes WHERE query_id != queryID()),
		toInt64OrZero((SELECT value FROM system.server_settings WHERE name = 'max_concurrent_queries' LIMIT 1))`, &used, &capacity) {
		r.usage("连接占用", used, capacity)
	} else {
		r.unavailable("连接占用", "读取 system.processes 与 max_concurrent_queries 失败")
	}

	// A snapshot only; no query_log history is read.
	var running, slow, long int64
	if inspectRow(ctx, db, `SELECT count(), countIf(elapsed >= 5), countIf(elapsed >= 60)
		FROM system.processes WHERE query_id != queryID()`, &running, &slow, &long) {
		r.add("运行中查询", "info", strconv.FormatInt(running, 10), "当前正在执行的查询数，不含本次巡检查询。")
		r.clickHouseQueryCount("慢查询（≥5秒）", slow, "当前执行至少 5 秒的查询数，仅当前快照，不含历史慢查询。")
		r.clickHouseQueryCount("长查询（≥60秒）", long, "当前执行至少 60 秒的查询数。ClickHouse 没有长事务概念，用它发现长时间运行的查询。")
	} else {
		r.unavailable("运行中查询", "无法读取 system.processes")
		r.unavailable("慢查询（≥5秒）", "无法读取 system.processes")
		r.unavailable("长查询（≥60秒）", "无法读取 system.processes")
	}

	r.largest(ctx, db, `SELECT database || '.' || name AS dd_live_table, toInt64(coalesce(total_bytes, 0)) AS dd_live_bytes
		FROM system.tables WHERE database = currentDatabase() AND engine NOT LIKE '%View' AND name NOT LIKE '.inner%'
		ORDER BY dd_live_bytes DESC, dd_live_table LIMIT 5`, "当前库数据及索引的估计占用，最多展示前 5 张。")

	r.count(ctx, db, "未完成 Mutation", `SELECT count() FROM system.mutations WHERE NOT is_done AND database = currentDatabase()`,
		"当前库尚未完成的 mutation 数，持续积压时检查磁盘、Keeper 连通性和后台任务。")

	// Replicated tables are optional: a standalone server has none.
	var replicated, delayed, readonly int64
	var maxDelay float64
	if inspectRow(ctx, db, `SELECT count(), toInt64(countIf(absolute_delay >= 10 OR is_readonly = 1)), toInt64(countIf(is_readonly = 1)),
		toFloat64(coalesce(max(absolute_delay), 0)) FROM system.replicas WHERE database = currentDatabase()`,
		&replicated, &delayed, &readonly, &maxDelay) {
		if replicated == 0 {
			r.add("复制状态", "info", "无复制表", "当前库没有 Replicated 表，不检查副本延迟。")
		} else {
			status := "ok"
			switch {
			case readonly > 0 || maxDelay >= 60:
				status = "critical"
			case delayed > 0 || maxDelay >= 10:
				status = "warning"
			}
			r.add("复制延迟", status, fmt.Sprintf("%.1f 秒", maxDelay),
				fmt.Sprintf("当前库 %d 张 Replicated 表的最大 absolute_delay，%d 张超过 10 秒或只读。10 秒关注，60 秒优先处理。", replicated, delayed))
			if readonly > 0 {
				r.add("只读副本", "critical", strconv.FormatInt(readonly, 10), "当前处于只读状态的 Replicated 表数量，请检查副本恢复及 ZooKeeper/Keeper 连通性。")
			}
		}
	} else {
		r.unavailable("复制状态", "无法读取 system.replicas，请检查权限和采集超时")
	}

	var usedDisk, totalDisk int64
	if inspectRow(ctx, db, `SELECT toInt64(coalesce(sum(total_space - free_space), 0)), toInt64(coalesce(sum(total_space), 0)) FROM system.disks`, &usedDisk, &totalDisk) {
		r.usage("磁盘占用", usedDisk, totalDisk)
	} else {
		r.unavailable("磁盘占用", "无法读取 system.disks 的空间统计")
	}
}

// clickHouseQueryCount marks a positive observation as a warning and keeps
// zero as a normal reading.
func (r *inspectionReport) clickHouseQueryCount(name string, n int64, note string) {
	status := "ok"
	if n > 0 {
		status = "warning"
	}
	r.add(name, status, strconv.FormatInt(n, 10), note)
}
