package main

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"
)

func (r *inspectionReport) add(name, status, value, note string) {
	r.Items = append(r.Items, inspectionItem{Name: name, Status: status, Value: value, Note: note})
}
func (r *inspectionReport) unavailable(name, note string) {
	r.add(name, "unavailable", "未取得", note+"。请检查权限、版本和采集超时。")
}
func (r *inspectionReport) usage(name string, used, capacity int64) {
	if capacity <= 0 || used < 0 {
		r.unavailable(name, "缺少用量或上限")
		return
	}
	ratio := float64(used) / float64(capacity) * 100
	status := "ok"
	if ratio >= 95 {
		status = "critical"
	} else if ratio >= 80 {
		status = "warning"
	}
	r.add(name, status, fmt.Sprintf("%.1f%%", ratio), fmt.Sprintf("实例已用 %d，上限 %d。达到 80%% 建议检查容量，95%% 以上优先处理。", used, capacity))
}

func inspectSource(ctx context.Context, src *source, trigger string) inspectionReport {
	r := inspectionReport{Kind: src.Info.Kind, Trigger: trigger, Started: time.Now()}
	ping, stop := context.WithTimeout(ctx, 4*time.Second)
	var err error
	if src.Info.Kind == "kafka" {
		err = src.kafkaRaw.Ping(ping)
	} else if src.Info.Kind == "redis" {
		err = src.cache.Ping(ping).Err()
	} else if src.Info.Kind == "elasticsearch" {
		err = src.es.ping(ping)
	} else if src.mongo != nil {
		err = src.mongo.ping(ping)
	} else if src.rabbit != nil {
		err = src.rabbit.ping(ping)
	} else if src.rocket != nil {
		err = src.rocket.ping(ping)
	} else {
		err = src.db.PingContext(ping)
	}
	stop()
	if err != nil {
		r.add("连接探测", "critical", "失败", "未能建立连接，请检查可用性、凭据或超时。其他检查未执行。")
	} else {
		r.add("连接探测", "ok", fmt.Sprintf("%.1f ms", time.Since(r.Started).Seconds()*1000), "使用当前连接池执行 PING。")
		switch src.Info.Kind {
		case "mysql":
			r.inspectMySQL(ctx, src.db)
		case "postgres":
			r.inspectPG(ctx, src.db)
		case "sqlite":
			r.inspectSQLite(ctx, src)
		case "redis":
			r.inspectRedis(ctx, src)
		case "clickhouse":
			r.inspectCH(ctx, src.db)
		case "doris":
			r.inspectDoris(ctx, src.db)
		case "kafka":
			r.inspectKafka(ctx, src)
		case "elasticsearch":
			r.inspectElasticsearch(ctx, src)
		case "mongodb":
			r.inspectMongo(ctx, src)
		case "rabbitmq":
			r.inspectRabbit(ctx, src)
		case "rocketmq":
			r.inspectRocket(ctx, src)
		}
	}
	r.Health = scoreInspection(r.Items)
	r.Duration = max(1, time.Since(r.Started).Milliseconds())
	return r
}

// All SQL is fixed metadata inspection. Never collect SQL texts, users,
// client addresses, error bodies or samples of the inspected data.
func inspectRow(ctx context.Context, db *sql.DB, stmt string, targets ...any) bool {
	q, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	return db.QueryRowContext(q, stmt).Scan(targets...) == nil
}
func (r *inspectionReport) count(ctx context.Context, db *sql.DB, name, stmt, note string) {
	var n int64
	if !inspectRow(ctx, db, stmt, &n) {
		r.unavailable(name, note)
		return
	}
	status := "ok"
	if n > 0 {
		status = "warning"
	}
	r.add(name, status, strconv.FormatInt(n, 10), note)
}

func (r *inspectionReport) largest(ctx context.Context, db *sql.DB, stmt, note string) {
	q, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	const name = "大表排行"
	rows, err := db.QueryContext(q, stmt)
	if err != nil {
		r.unavailable(name, note)
		return
	}
	defer rows.Close()
	var sizes []string
	var largest int64
	for rows.Next() {
		var table string
		var n int64
		if rows.Scan(&table, &n) != nil {
			r.unavailable(name, note)
			return
		}
		largest = max(largest, n)
		sizes = append(sizes, fmt.Sprintf("%s · %.2f MiB", table, float64(n)/(1<<20)))
	}
	if rows.Err() != nil {
		r.unavailable(name, note)
		return
	}
	status := "info"
	value := "无可见普通表"
	if len(sizes) > 0 {
		value = fmt.Sprintf("%.2f MiB", float64(largest)/(1<<20))
		note += " " + strings.Join(sizes, "，")
		if largest >= 10<<30 {
			status = "warning"
			note += "。单表已达 10 GiB，请核对空间增长和维护窗口。"
		}
	}
	r.add(name, status, value, note)
}

func (r *inspectionReport) inspectMySQL(ctx context.Context, db *sql.DB) {
	var used, total int64
	if inspectRow(ctx, db, `SELECT VARIABLE_VALUE,@@GLOBAL.max_connections FROM performance_schema.global_status WHERE VARIABLE_NAME='Threads_connected'`, &used, &total) {
		r.usage("连接占用", used, total)
	} else {
		r.unavailable("连接占用", "读取 Threads_connected 与 max_connections 失败")
	}
	r.count(ctx, db, "锁等待", `SELECT COUNT(DISTINCT REQUESTING_ENGINE_TRANSACTION_ID) FROM performance_schema.data_lock_waits HAVING @@performance_schema=1`, "实例当前等待 InnoDB 数据锁的事务数。存在等待时排查阻塞链。")
	r.count(ctx, db, "长事务", `SELECT COUNT(*) FROM information_schema.innodb_trx WHERE trx_started<=NOW()-INTERVAL 60 SECOND`, "实例持续至少 60 秒的 InnoDB 事务数，需 PROCESS 权限。")
	var slow int64
	var threshold float64
	if inspectRow(ctx, db, `SELECT VARIABLE_VALUE,@@GLOBAL.long_query_time FROM performance_schema.global_status WHERE VARIABLE_NAME='Slow_queries'`, &slow, &threshold) {
		r.add("慢 SQL", "info", strconv.FormatInt(slow, 10), fmt.Sprintf("实例 Slow_queries 累计次数，当前全局阈值 %.3f 秒。请对比相邻报告，留意计数重置。", threshold))
	} else {
		r.unavailable("慢 SQL", "无法提取 Slow_queries 累计次数")
	}
	r.largest(ctx, db, `SELECT table_name, COALESCE(data_length,0)+COALESCE(index_length,0) AS bytes
	FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE' ORDER BY bytes DESC,table_name LIMIT 5`, "当前库数据及索引的估计占用，最多展示前 5 张。")
	r.count(ctx, db, "未用索引", `SELECT COUNT(*) FROM sys.schema_unused_indexes WHERE object_schema=DATABASE() HAVING @@performance_schema=1`, "统计期间无读取的二级索引数量。需结合重启时间和完整业务周期评估，勿直接删除。")
	r.inspectReplica(ctx, db)
}

func (r *inspectionReport) inspectPG(ctx context.Context, db *sql.DB) {
	var used, total int64
	if inspectRow(ctx, db, `SELECT COUNT(*),current_setting('max_connections')::int FROM pg_catalog.pg_stat_activity WHERE backend_type='client backend'`, &used, &total) {
		r.usage("连接占用", used, total)
	} else {
		r.unavailable("连接占用", "无法取得实例连接统计")
	}
	// A restricted account can see other sessions with NULL fields. Avoid
	// reporting false zeros for locks and durations in that situation.
	var stats, activities bool
	inspectRow(ctx, db, `SELECT pg_catalog.pg_has_role(current_user,'pg_read_all_stats','USAGE'),current_setting('track_activities')::boolean`, &stats, &activities)
	for _, c := range []struct{ name, where, note string }{
		{"锁等待", "wait_event_type='Lock'", "当前库等待锁的会话数。存在等待时请排查阻塞链。"},
		{"长事务", "xact_start<=now()-interval '60 seconds'", "当前库持续至少 60 秒的事务数，含空闲事务。"},
		{"慢 SQL", "state='active' AND query_start<=now()-interval '5 seconds'", "当前库执行至少 5 秒的活跃请求数。仅当前快照，不含历史慢查询。"},
	} {
		if !stats || !activities {
			r.unavailable(c.name, "需确认 pg_read_all_stats 权限和 track_activities")
			continue
		}
		r.count(ctx, db, c.name, `SELECT COUNT(*) FROM pg_catalog.pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND `+c.where, c.note)
	}
	r.largest(ctx, db, `SELECT schemaname||'.'||relname,pg_catalog.pg_total_relation_size(relid) AS bytes FROM pg_catalog.pg_stat_user_tables WHERE pg_catalog.has_table_privilege(relid,'SELECT') ORDER BY bytes DESC,schemaname,relname LIMIT 5`, "当前库可读用户表的总占用，含索引与 TOAST，最多展示前 5 张。")
	r.count(ctx, db, "未用索引", `SELECT COUNT(*) FROM pg_catalog.pg_stat_user_indexes s JOIN pg_catalog.pg_index i ON i.indexrelid=s.indexrelid WHERE s.idx_scan=0 AND NOT i.indisunique AND pg_catalog.has_table_privilege(s.relid,'SELECT') HAVING current_setting('track_counts')::boolean`, "当前库统计周期内未扫描的非唯一索引数量。请结合重置时间和业务周期评估，勿直接删除。")
	r.inspectReplica(ctx, db)
}

func (r *inspectionReport) inspectSQLite(ctx context.Context, src *source) {
	var result string
	if !inspectRow(ctx, src.db, "PRAGMA quick_check(1)", &result) {
		r.unavailable("存储完整性", "quick_check 失败")
	} else if result != "ok" {
		r.add("存储完整性", "critical", "检查异常", "SQLite quick_check 发现异常，请核实备份。")
	} else {
		r.add("存储完整性", "ok", "通过", "SQLite quick_check 未发现异常。")
	}
	r.count(ctx, src.db, "外键异常", "SELECT COUNT(*) FROM pragma_foreign_key_check", "检查已有外键引用是否完整。")
	r.count(ctx, src.db, "缺少主键", `SELECT COUNT(*) FROM sqlite_master m WHERE m.type='table' AND m.name NOT LIKE 'sqlite_%' AND NOT EXISTS(SELECT 1 FROM pragma_table_info(m.name) p WHERE p.pk>0)`, "没有主键的表无法按主键进行增量同步。")
	var tables, indexes int
	if inspectRow(ctx, src.db, `SELECT COUNT(*) FILTER (WHERE type='table'),COUNT(*) FILTER (WHERE type='index') FROM sqlite_master WHERE type IN ('table','index')`, &tables, &indexes) {
		r.add("表和索引", "info", fmt.Sprintf("%d 表 · %d 索引", tables, indexes), "含自动生成的唯一索引。示例库不维护索引扫描计数。")
	} else {
		r.unavailable("表和索引", "无法读取 sqlite_master")
	}
	var volume int64
	if inspectRow(ctx, src.db, "SELECT page_count*page_size FROM pragma_page_count,pragma_page_size", &volume) {
		r.add("数据库大小", "info", fmt.Sprintf("%.1f KiB", float64(volume)/1024), "页数与页大小的乘积，包含当前分配的空闲页。")
	} else {
		r.unavailable("数据库大小", "无法读取 SQLite 页统计")
	}
}

func (r *inspectionReport) inspectRedis(ctx context.Context, src *source) {
	raw, err := src.cache.Info(ctx, "clients", "memory", "replication").Result()
	if err != nil {
		r.unavailable("实例统计", "Redis INFO 不可用")
	} else {
		stats := map[string]string{}
		for _, line := range strings.Split(raw, "\n") {
			key, value, ok := strings.Cut(strings.TrimSpace(line), ":")
			if ok {
				stats[key] = value
			}
		}
		num := func(k string) int64 {
			n, err := strconv.ParseInt(stats[k], 10, 64)
			if err != nil {
				return -1
			}
			return n
		}
		r.usage("连接占用", num("connected_clients"), num("maxclients"))
		if used, cap := num("used_memory"), num("maxmemory"); used >= 0 && cap == 0 {
			r.add("内存占用", "info", fmt.Sprintf("%.2f MiB", float64(used)/(1<<20)), "未设置 maxmemory 上限。请核对宿主机的可用容量。")
		} else {
			r.usage("内存占用（字节）", used, cap)
		}
		if blocked := num("blocked_clients"); blocked >= 0 {
			r.add("阻塞客户端", "info", strconv.FormatInt(blocked, 10), "blocked_clients，含正常等待阻塞命令的客户端。")
		} else {
			r.unavailable("阻塞客户端", "无法读取 blocked_clients")
		}
		switch stats["role"] {
		case "master":
			if n := num("connected_slaves"); n >= 0 {
				r.add("连接副本", "info", strconv.FormatInt(n, 10), "当前已连接副本数。")
			} else {
				r.unavailable("连接副本", "无法读取副本数量")
			}
		case "slave", "replica":
			if stats["master_link_status"] == "up" {
				r.add("复制链路", "ok", "正常", "副本已连接上游。")
			} else {
				r.add("复制链路", "critical", "未连接", "主从连接异常，请核查复制状态。")
			}
		default:
			r.unavailable("复制链路", "无法读取复制角色")
		}
	}
	if n, err := src.cache.Do(ctx, "SLOWLOG", "LEN").Int64(); err == nil {
		r.add("慢日志条数", "info", strconv.FormatInt(n, 10), "当前保留的慢日志条数，未读取任何命令内容。")
	} else {
		r.unavailable("慢日志条数", "需要 SLOWLOG LEN 权限")
	}
}
