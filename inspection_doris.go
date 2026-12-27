package main

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
)

// Fixed metadata projections only: SHOW FULL PROCESSLIST, SHOW FRONTENDS and
// SHOW BACKENDS. Node host addresses, users and SQL texts stay on the server;
// the report contains counts only.
func (r *inspectionReport) inspectDoris(ctx context.Context, db *sql.DB) {
	collectDorisSample(ctx, db, false).inspect(r)
	r.dorisNodes(ctx, db)

	// Table sizes need a reachable BE; if none is available the check reports
	// unavailable instead of failing the whole inspection.
	r.largest(ctx, db, `SELECT CONCAT(TABLE_SCHEMA,'.',TABLE_NAME) AS dd_live_table,
		COALESCE(DATA_LENGTH,0)+COALESCE(INDEX_LENGTH,0) AS dd_live_bytes
		FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE'
		ORDER BY dd_live_bytes DESC, dd_live_table LIMIT 5`, "当前库表的数据及索引占用估计，最多展示前 5 张。")
}

func (s dorisSample) inspect(r *inspectionReport) {
	if s.connections == nil {
		for _, name := range []string{"连接占用", "当前连接", "运行中查询", "慢查询（≥5秒）", "长查询（≥60秒）"} {
			r.unavailable(name, dorisProcessIssue)
		}
		return
	}
	if s.capacity > 0 {
		r.usage("连接占用", *s.connections, s.capacity)
	} else {
		r.unavailable("连接占用", "无法读取 qe_max_connection，请检查 ADMIN 权限")
	}
	r.add("当前连接", "info", strconv.FormatInt(*s.connections, 10),
		"当前 FE 上当前账号可见的连接数（不含本次巡检查询）；普通账号可能只能看到自己的连接。")
	if s.active == nil {
		for _, name := range []string{"运行中查询", "慢查询（≥5秒）", "长查询（≥60秒）"} {
			r.unavailable(name, dorisCommandIssue)
		}
		return
	}
	r.add("运行中查询", "info", strconv.FormatInt(*s.active, 10), "正在执行的查询数，不含本次巡检查询。")
	if s.slow == nil || s.long == nil {
		r.unavailable("慢查询（≥5秒）", dorisDurationIssue)
		r.unavailable("长查询（≥60秒）", dorisDurationIssue)
		return
	}
	r.dorisQueryCount("慢查询（≥5秒）", *s.slow, "当前执行至少 5 秒的查询数，仅当前快照，不含历史慢查询。")
	r.dorisQueryCount("长查询（≥60秒）", *s.long, "当前执行至少 60 秒的查询数，用于发现长时间运行的查询。")
}

func (r *inspectionReport) dorisNodes(ctx context.Context, db *sql.DB) {
	for _, node := range []struct {
		name, stmt, note string
	}{{
		"FE 节点", "SHOW FRONTENDS",
		"当前 FE 集群存活节点数 / 总数，包含 Master、Follower 与 Observer；节点失联时先检查 FE 进程、网络与元数据日志。",
	}, {
		"BE 节点", "SHOW BACKENDS",
		"当前 BE 节点存活数 / 总数；无存活 BE 时查询无法扫描数据，写入和建表也会受影响。",
	}} {
		rows, err := dorisQuery(ctx, db, node.stmt, "alive")
		if err != nil {
			r.unavailable(node.name, "无法读取 "+node.stmt+"，请检查 ADMIN 权限和采集超时")
			continue
		}
		alive := 0
		complete := true
		for _, row := range rows {
			switch strings.ToLower(strings.TrimSpace(row["alive"])) {
			case "true", "1":
				alive++
			case "false", "0":
			default:
				complete = false
			}
		}
		if !complete {
			r.unavailable(node.name, "节点列表中缺少有效的 Alive 字段")
			continue
		}
		status := "ok"
		if len(rows) == 0 || alive == 0 {
			status = "critical"
		} else if alive < len(rows) {
			status = "warning"
		}
		r.add(node.name, status, fmt.Sprintf("%d/%d", alive, len(rows)), node.note)
	}
}

func (r *inspectionReport) dorisQueryCount(name string, n int64, note string) {
	status := "ok"
	if n > 0 {
		status = "warning"
	}
	r.add(name, status, strconv.FormatInt(n, 10), note)
}
