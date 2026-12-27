package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const diagnosticSQLLimit = 100

type sqlDiagnosticColumn struct {
	key, label, format string
}

type sqlDiagnosticView struct {
	title, query string
	columns      []sqlDiagnosticColumn
}

// Never select SQL text, exception messages, mutation commands or file paths.
// The slow-query digest is the server's existing normalized query identifier.
// Current merges and queued replica operations describe different populations.
var clickHouseDiagnostics = map[string]sqlDiagnosticView{
	"slow": {
		"当前节点最近一小时慢查询",
		`SELECT query_kind AS verb, toString(normalized_query_hash) AS digest,
			count() AS calls, sum(query_duration_ms) AS total_ms,
			round(avg(query_duration_ms), 2) AS avg_ms, max(query_duration_ms) AS max_ms,
			sum(read_rows) AS rows_read, sum(read_bytes) AS bytes_read, max(memory_usage) AS peak_bytes
		FROM system.query_log
		WHERE event_date >= today() - 1 AND event_time >= now() - INTERVAL 1 HOUR
			AND current_database = currentDatabase() AND type = 'QueryFinish'
			AND is_initial_query = 1 AND query_duration_ms >= 5000
		GROUP BY query_kind, normalized_query_hash
		ORDER BY total_ms DESC, digest LIMIT 101`,
		[]sqlDiagnosticColumn{
			{"verb", "类型", "verb"}, {"digest", "查询指纹", "id"}, {"calls", "次数", "count"},
			{"total_ms", "累计 ms", "count"}, {"avg_ms", "平均 ms", "number"}, {"max_ms", "最长 ms", "count"},
			{"rows_read", "读取行数", "count"}, {"bytes_read", "读取字节", "count"}, {"peak_bytes", "峰值内存字节", "count"},
		},
	},
	"merges": {
		"当前库合并与副本队列",
		`SELECT tbl, sum(active_count) AS running, sum(queued_count) AS waiting,
			max(active_seconds) AS longest, max(queued_seconds) AS oldest,
			sum(part_count) AS merging_parts, sum(part_bytes) AS merging_bytes
		FROM (
			SELECT table AS tbl, count() AS active_count, toUInt64(0) AS queued_count,
				max(toUInt64(elapsed)) AS active_seconds, toUInt64(0) AS queued_seconds,
				sum(num_parts) AS part_count, sum(total_size_bytes_compressed) AS part_bytes
			FROM system.merges WHERE database = currentDatabase() AND is_mutation = 0 GROUP BY table
			UNION ALL
			SELECT table, toUInt64(0), count(), toUInt64(0),
				max(toUInt64(greatest(0, dateDiff('second', create_time, now())))), toUInt64(0), toUInt64(0)
			FROM system.replication_queue
			WHERE database = currentDatabase() AND type = 'MERGE_PARTS' AND is_currently_executing = 0
			GROUP BY table
		) GROUP BY tbl ORDER BY waiting DESC, oldest DESC, longest DESC, tbl LIMIT 101`,
		[]sqlDiagnosticColumn{
			{"tbl", "表", "name"}, {"running", "合并中", "count"}, {"waiting", "副本待合并", "count"},
			{"longest", "最长执行秒数", "count"}, {"oldest", "最长等待秒数", "count"},
			{"merging_parts", "合并中 Parts", "count"}, {"merging_bytes", "合并中字节", "count"},
		},
	},
	"mutations": {
		"当前库未完成或有失败记录的 Mutation",
		`SELECT table AS tbl, mutation_id AS mid, toString(create_time) AS created,
			is_done AS done, parts_to_do AS remaining, notEmpty(latest_fail_reason) AS failed,
			if(latest_fail_time = 0, '', toString(latest_fail_time)) AS failure_time
		FROM system.mutations
		WHERE database = currentDatabase() AND (is_done = 0 OR notEmpty(latest_fail_reason))
		ORDER BY failed DESC, latest_fail_time DESC, create_time, tbl LIMIT 101`,
		[]sqlDiagnosticColumn{
			{"tbl", "表", "name"}, {"mid", "Mutation ID", "mutation"}, {"created", "创建时间", "time"},
			{"done", "已完成", "bool"}, {"remaining", "剩余 Parts", "count"}, {"failed", "有失败记录", "bool"},
			{"failure_time", "最近失败时间", "time"},
		},
	},
	"capacity": {
		"当前库活跃 Parts 容量",
		`SELECT table AS tbl, sum(bytes_on_disk) AS disk_bytes,
			sum(data_compressed_bytes) AS compressed, sum(data_uncompressed_bytes) AS uncompressed,
			sum(rows) AS row_count, count() AS parts
		FROM system.parts WHERE active AND database = currentDatabase()
		GROUP BY table ORDER BY disk_bytes DESC, tbl LIMIT 101`,
		[]sqlDiagnosticColumn{
			{"tbl", "表", "name"}, {"disk_bytes", "磁盘字节", "count"}, {"compressed", "压缩数据字节", "count"},
			{"uncompressed", "原始数据字节", "count"}, {"row_count", "物理行数", "count"}, {"parts", "活跃 Parts", "count"},
		},
	},
}

// Doris SHOW commands have version-dependent extra columns. Only the keys
// below may leave the server process. In particular, URLs, labels, errors,
// task details, host addresses and user names never enter the response.
var dorisDiagnostics = map[string]sqlDiagnosticView{
	"frontends": {
		"FE 节点", "SHOW FRONTENDS",
		[]sqlDiagnosticColumn{
			{"name", "节点标记", "node"}, {"role", "角色", "role"}, {"ismaster", "主节点", "bool"},
			{"alive", "存活", "bool"}, {"join", "已加入", "bool"}, {"replayedjournalid", "日志回放 ID", "id"},
			{"lastheartbeat", "最近心跳", "time"}, {"laststarttime", "最近启动", "time"},
		},
	},
	"backends": {
		"BE 节点", "SHOW BACKENDS",
		[]sqlDiagnosticColumn{
			{"backendid", "BE ID", "id"}, {"alive", "存活", "bool"}, {"systemdecommissioned", "退役中", "bool"},
			{"tabletnum", "Tablet 数", "count"}, {"usedpct", "空间使用率", "pct"}, {"maxdiskusedpct", "最高磁盘使用率", "pct"},
			{"availcapacity", "可用空间", "size"}, {"totalcapacity", "总空间", "size"}, {"lastheartbeat", "最近心跳", "time"},
		},
	},
	"tablets": {
		"按库汇总的 Tablet 健康", "SHOW PROC '/cluster_health/tablet_health'",
		[]sqlDiagnosticColumn{
			{"dbid", "库 ID", "id"}, {"dbname", "数据库", "name"}, {"tabletnum", "Tablet 数", "count"},
			{"healthynum", "健康", "count"}, {"replicamissingnum", "缺副本", "count"},
			{"versionincompletenum", "版本不全", "count"}, {"replicarelocatingnum", "迁移中", "count"},
			{"unrecoverablenum", "不可恢复", "count"}, {"inconsistentnum", "不一致", "count"},
		},
	},
	"loads": {
		"当前库导入任务", "SHOW LOAD ORDER BY CreateTime DESC LIMIT 101",
		[]sqlDiagnosticColumn{
			{"jobid", "任务 ID", "id"}, {"state", "状态", "state"}, {"type", "类型", "load"},
			{"progress", "进度", "progress"}, {"createtime", "创建时间", "time"},
			{"loadstarttime", "导入开始", "time"}, {"loadfinishtime", "导入结束", "time"},
		},
	},
}

func diagnosticSQL(ctx context.Context, src *source, view string) (result, error) {
	if src == nil || src.db == nil {
		return result{}, errors.New("诊断连接不可用")
	}
	var spec sqlDiagnosticView
	switch src.Info.Kind {
	case "clickhouse":
		spec = clickHouseDiagnostics[view]
	case "doris":
		spec = dorisDiagnostics[view]
	}
	if spec.query == "" {
		return result{}, errors.New("当前引擎不支持此诊断视图")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	rows, err := src.db.QueryContext(ctx, spec.query)
	if err == nil {
		defer rows.Close()
		var out result
		out, err = collectSQLDiagnostic(rows, spec)
		if err == nil && ctx.Err() == nil {
			return out, nil
		}
	}
	if ctx.Err() != nil {
		return result{}, fmt.Errorf("%s读取超时或已取消", spec.title)
	}
	return result{}, fmt.Errorf("无法完整读取%s，请核对元数据权限、版本和连接状态", spec.title)
}

type discardDiagnosticField struct{}

func (discardDiagnosticField) Scan(any) error { return nil }

func collectSQLDiagnostic(rows *sql.Rows, spec sqlDiagnosticView) (result, error) {
	out := result{Rows: [][]any{}}
	columns, err := rows.Columns()
	if err != nil || len(columns) > 128 {
		return result{}, errors.New("诊断列不可用")
	}
	index := make(map[string]int)
	dest := make([]any, len(columns))
	for i, name := range columns {
		key := strings.ToLower(name)
		if _, exists := index[key]; exists {
			return result{}, errors.New("诊断列重复")
		}
		index[key] = i
		dest[i] = discardDiagnosticField{}
	}
	values := make([]sql.NullString, len(spec.columns))
	for i, col := range spec.columns {
		pos, ok := index[col.key]
		if !ok {
			return result{}, errors.New("诊断列缺失")
		}
		dest[pos] = &values[i]
		typ := "String"
		if col.format == "number" || col.format == "count" {
			typ = "Number"
		}
		out.Columns = append(out.Columns, field{Name: col.label, Type: typ})
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return result{}, err
		}
		if spec.columns[0].key == "dbid" && strings.EqualFold(values[0].String, "Total") {
			continue // Doris appends a synthetic cluster total.
		}
		if len(out.Rows) == diagnosticSQLLimit {
			out.Truncated = true
			break
		}
		row := make([]any, len(values))
		for i, col := range spec.columns {
			val, ok := sqlDiagnosticValue(col.format, values[i].String)
			if !ok {
				return result{}, errors.New("诊断值无效")
			}
			row[i] = val
		}
		out.add(row, diagnosticSQLLimit)
	}
	if err := rows.Err(); err != nil {
		return result{}, err
	}
	return out, nil
}

var (
	sqlDiagName     = regexp.MustCompile(`^[\p{L}_][\p{L}\p{N}_-]{0,127}$`)
	sqlDiagMutation = regexp.MustCompile(`^(mutation_[0-9]+\.txt|[0-9]+)$`)
	sqlDiagSize     = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?\s*([KMGTPE]?B)$`)
	sqlDiagProgress = regexp.MustCompile(`^(ETL:\s*)?[0-9]+(\.[0-9]+)?%(;\s*LOAD:\s*[0-9]+(\.[0-9]+)?%)?$`)
)

func sqlDiagnosticValue(format, raw string) (any, bool) {
	v := strings.TrimSpace(raw)
	if len(v) > 512 {
		return nil, false
	}
	switch format {
	case "id", "count":
		n, err := strconv.ParseUint(v, 10, 64)
		if format == "id" {
			return v, err == nil
		}
		return n, err == nil
	case "number", "pct":
		if format == "pct" {
			v = strings.TrimSpace(strings.TrimSuffix(v, "%"))
		}
		n, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
			return nil, false
		}
		if format == "pct" {
			return strconv.FormatFloat(n, 'f', -1, 64) + "%", n <= 100
		}
		return n, true
	case "time":
		if v == "" || v == "NULL" || v == "N/A" || v == "\\N" {
			return nil, true
		}
		_, err := time.Parse(time.DateTime, v)
		return v, err == nil
	case "bool":
		b, err := strconv.ParseBool(v)
		if b {
			return "是", true
		}
		return "否", err == nil
	case "size":
		return v, sqlDiagSize.MatchString(v)
	case "progress":
		if sqlDiagProgress.MatchString(v) {
			return v, true
		}
		return nil, true
	case "role", "state", "load":
		switch strings.ToUpper(v) {
		case "FOLLOWER", "OBSERVER", "MASTER", "LEADER", "REPLICA", "PENDING", "ETL", "LOADING", "QUORUM_FINISHED",
			"FINISHED", "CANCELLED", "FAILED", "BROKER", "SPARK", "INSERT", "MYSQL_LOAD", "MINI", "ROUTINE_LOAD", "STREAM_LOAD":
			return strings.ToUpper(v), true
		}
		return "未知", v != ""
	case "verb":
		return liveCommand(v), v != ""
	case "name", "mutation", "node":
		if v == "" {
			return nil, false
		}
		if format == "mutation" && sqlDiagMutation.MatchString(v) || format == "name" && sqlDiagName.MatchString(v) && !liveSensitive.MatchString(strings.ReplaceAll(v, "-", "_")) {
			return v, true
		}
		sum := sha256.Sum256([]byte(v))
		return fmt.Sprintf("#%x", sum[:6]), true
	}
	return nil, false
}
