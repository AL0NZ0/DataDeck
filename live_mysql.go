package main

import (
	"context"
	"database/sql"
	"strings"
)

// Read only fixed metadata projections. Keep instance counters separate from
// the current database's diagnostics. Timers in the digest table are picoseconds.
func sampleMySQL(ctx context.Context, src *source, r *liveSnapshot) {
	db := src.db
	var maxConn uint64
	var enabled bool
	if err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.max_connections AS dd_live_max, @@GLOBAL.performance_schema").Scan(&maxConn, &enabled); err != nil {
		for _, section := range []string{"metrics", "sessions", "locks", "slow"} {
			r.Issues[section] = "MySQL 采样失败，请检查连接和采集超时"
		}
		return
	}
	r.Values["maxConnections"] = float64(maxConn)
	if !mysqlLiveStatus(ctx, db, r) {
		r.Issues["metrics"] = "部分实例指标不可用，请检查全局状态变量和采集超时"
	}
	if r.mode == sampleSummary {
		return
	}
	if _, ok := r.Values["deadlocks"]; !ok {
		var events uint64
		err := db.QueryRowContext(ctx, "SELECT COUNT AS dd_live_deadlocks FROM information_schema.innodb_metrics WHERE NAME='lock_deadlocks' AND STATUS='enabled'").Scan(&events)
		if err != nil {
			r.Issues["deadlocks"] = "未取得 lock_deadlocks，请检查 PROCESS 权限和 InnoDB 统计开关"
		} else {
			r.Values["deadlocks"] = float64(events)
		}
	}
	if !enabled {
		for _, section := range []string{"sessions", "locks", "slow"} {
			r.Issues[section] = "performance_schema 未启用"
		}
		return
	}
	if r.mode == sampleInteractive && !mysqlLiveLocks(ctx, db, r) {
		r.Issues["locks"] = "未能读取 InnoDB 锁等待，请检查 data_lock_waits、data_locks 和 threads 读权限"
	}
	if r.mode == sampleInteractive && !mysqlLiveSessions(ctx, db, r) {
		r.Issues["sessions"] = "未能读取会话，请检查 performance_schema.threads 读权限"
	}
	if !mysqlLiveDigests(ctx, db, r) {
		r.Issues["slow"] = "无法读取语句摘要，请检查 statements_digest 配置与 Performance Schema 读权限"
	}
}

func mysqlLiveStatus(ctx context.Context, db *sql.DB, r *liveSnapshot) bool {
	// Questions counts client statements. The TPS approximation deliberately
	// counts explicit COMMIT and ROLLBACK only, not autocommit transactions.
	rows, err := db.QueryContext(ctx, `SHOW GLOBAL STATUS WHERE Variable_name IN (
		'Questions','Com_commit','Com_rollback','Threads_connected','Threads_running',
		'Innodb_deadlocks','Slow_queries','Innodb_row_lock_current_waits','Uptime','Innodb_buffer_pool_read_requests','Innodb_buffer_pool_reads')`)
	if err != nil {
		return false
	}
	defer rows.Close()
	status := map[string]uint64{}
	for rows.Next() {
		var name string
		var n uint64
		if err := rows.Scan(&name, &n); err != nil {
			return false
		}
		status[strings.ToLower(name)] = n
	}
	if rows.Err() != nil {
		return false
	}
	for name, key := range map[string]string{
		"threads_connected": "connections", "threads_running": "active",
		"slow_queries": "slowTotal", "innodb_row_lock_current_waits": "waiting",
	} {
		if n, ok := status[name]; ok {
			r.Values[key] = float64(n)
		}
	}
	r.Uptime = status["uptime"]
	if n, ok := status["questions"]; ok {
		r.Counters["qps"] = n
	}
	commits, hasCommits := status["com_commit"]
	rollbacks, hasRollbacks := status["com_rollback"]
	if hasCommits && hasRollbacks {
		r.Counters["tps"] = commits + rollbacks
	}
	reads, ok := status["innodb_buffer_pool_reads"]
	if requests := status["innodb_buffer_pool_read_requests"]; ok && requests > 0 && reads <= requests {
		r.Values["cacheHit"] = 100 * float64(requests-reads) / float64(requests)
	}
	if n, ok := status["innodb_deadlocks"]; ok {
		r.Values["deadlocks"] = float64(n)
		delete(status, "innodb_deadlocks")
	}
	return len(status) == 10
}

func mysqlLiveLocks(ctx context.Context, db *sql.DB, r *liveSnapshot) bool {
	// Map Performance Schema thread IDs to client connection IDs. Do not
	// project LOCK_DATA, which may contain application keys and values.
	rows, err := db.QueryContext(ctx, `SELECT DISTINCT w.PROCESSLIST_ID AS dd_live_waiter,
		b.PROCESSLIST_ID, CONCAT(l.OBJECT_NAME, ' · ', l.LOCK_TYPE)
		FROM performance_schema.data_lock_waits d
		JOIN performance_schema.data_locks l ON l.ENGINE=d.ENGINE AND l.ENGINE_LOCK_ID=d.REQUESTING_ENGINE_LOCK_ID
		JOIN performance_schema.threads w ON w.THREAD_ID=d.REQUESTING_THREAD_ID
		JOIN performance_schema.threads b ON b.THREAD_ID=d.BLOCKING_THREAD_ID
		WHERE d.ENGINE='INNODB' AND CAST(l.OBJECT_SCHEMA AS BINARY)=CAST(DATABASE() AS BINARY)
		AND w.PROCESSLIST_ID<>CONNECTION_ID() AND b.PROCESSLIST_ID<>CONNECTION_ID()
		ORDER BY dd_live_waiter,b.PROCESSLIST_ID LIMIT 101`)
	if err != nil {
		return false
	}
	defer rows.Close()
	var waiting []string
	for rows.Next() {
		if len(r.Locks) == 100 {
			r.Issues["locks"] = "锁等待关系仅展示前 100 条"
			break
		}
		edge := liveLock{Seconds: -1}
		if err := rows.Scan(&edge.Waiting, &edge.Blocking, &edge.Resource); err != nil {
			return false
		}
		r.Locks = append(r.Locks, edge)
		waiting = append(waiting, edge.Waiting)
	}
	if rows.Err() != nil || rows.Close() != nil {
		return false
	}
	if len(waiting) > 0 && !mysqlLiveLockTimes(ctx, db, r, waiting) {
		if r.Issues["locks"] != "" {
			r.Issues["locks"] += "。"
		}
		r.Issues["locks"] += "未取得等待时长，读取 innodb_trx 需要 PROCESS 权限"
	}
	return true
}

// INNODB_TRX requires a separate privilege. A denied timing query must not
// hide the relationships already obtained from Performance Schema.
func mysqlLiveLockTimes(ctx context.Context, db *sql.DB, r *liveSnapshot, waiting []string) bool {
	rows, err := db.QueryContext(ctx, `SELECT trx_mysql_thread_id AS dd_live_id, GREATEST(0,TIMESTAMPDIFF(SECOND,trx_wait_started,NOW()))
		FROM information_schema.innodb_trx WHERE trx_wait_started IS NOT NULL AND FIND_IN_SET(trx_mysql_thread_id,?) LIMIT 100`, strings.Join(waiting, ","))
	if err != nil {
		return false
	}
	defer rows.Close()
	durations := map[string]float64{}
	for rows.Next() {
		var id string
		var seconds float64
		if rows.Scan(&id, &seconds) != nil {
			return false
		}
		durations[id] = seconds
	}
	if rows.Err() != nil {
		return false
	}
	for i, edge := range r.Locks {
		if seconds, ok := durations[edge.Waiting]; ok {
			r.Locks[i].Seconds = seconds
		}
	}
	return true
}

func mysqlLiveSessions(ctx context.Context, db *sql.DB, r *liveSnapshot) bool {
	// Keep idle holders of locks even when the blocker is no longer executing
	// a statement. Never show SQL from a different default database.
	var involved []string
	waiting := map[string]bool{}
	for _, edge := range r.Locks {
		involved = append(involved, edge.Waiting, edge.Blocking)
		waiting[edge.Waiting] = true
	}
	ids := strings.Join(involved, ",")
	rows, err := db.QueryContext(ctx, `SELECT PROCESSLIST_ID AS dd_live_id, PROCESSLIST_COMMAND,
		COALESCE(PROCESSLIST_TIME,-1), IF(CAST(PROCESSLIST_DB AS BINARY)=CAST(DATABASE() AS BINARY),LEFT(COALESCE(PROCESSLIST_INFO,''),2048),'')
		FROM performance_schema.threads WHERE TYPE='FOREGROUND' AND PROCESSLIST_ID<>CONNECTION_ID()
		AND ((CAST(PROCESSLIST_DB AS BINARY)=CAST(DATABASE() AS BINARY) AND PROCESSLIST_COMMAND<>'Sleep') OR FIND_IN_SET(PROCESSLIST_ID,?))
		ORDER BY FIND_IN_SET(PROCESSLIST_ID,?)>0 DESC, PROCESSLIST_TIME DESC, PROCESSLIST_ID LIMIT 101`, ids, ids)
	if err != nil {
		return false
	}
	defer rows.Close()
	for rows.Next() {
		if len(r.Sessions) == 100 {
			r.Issues["sessions"] = "仅展示 100 个会话，优先保留锁等待和阻塞会话"
			break
		}
		var s liveSession
		if rows.Scan(&s.ID, &s.State, &s.Seconds, &s.SQL) != nil {
			return false
		}
		if waiting[s.ID] {
			s.Wait = "InnoDB 数据锁"
		}
		r.Sessions = append(r.Sessions, s)
	}
	return rows.Err() == nil
}

func mysqlLiveDigests(ctx context.Context, db *sql.DB, r *liveSnapshot) bool {
	var enabled int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) AS dd_live_consumers FROM performance_schema.setup_consumers
		WHERE NAME IN ('global_instrumentation','statements_digest') AND ENABLED='YES'`).Scan(&enabled); err != nil || enabled != 2 {
		return false
	}
	// Use normalized DIGEST_TEXT, never QUERY_SAMPLE_TEXT. Every monitor
	// SELECT has a dd_live_ alias so it can be excluded from the ranking.
	rows, err := db.QueryContext(ctx, `SELECT LEFT(DIGEST_TEXT,2048) AS dd_live_digest, COUNT_STAR, AVG_TIMER_WAIT/1e9,
		MAX_TIMER_WAIT/1e9, SUM_TIMER_WAIT/1e9, DIGEST FROM performance_schema.events_statements_summary_by_digest
		WHERE CAST(SCHEMA_NAME AS BINARY)=CAST(DATABASE() AS BINARY) AND DIGEST IS NOT NULL AND DIGEST_TEXT IS NOT NULL
		AND COUNT_STAR>0 AND SUM_TIMER_WAIT>0 AND LOCATE('dd_live_',LOWER(DIGEST_TEXT))=0
		AND DIGEST_TEXT NOT LIKE 'SHOW GLOBAL STATUS%'
		ORDER BY AVG_TIMER_WAIT DESC, MAX_TIMER_WAIT DESC, DIGEST LIMIT 20`)
	if err != nil {
		return false
	}
	defer rows.Close()
	for rows.Next() {
		var d liveStatement
		if rows.Scan(&d.SQL, &d.Calls, &d.AvgMs, &d.MaxMs, &d.TotalMs, &d.key) != nil {
			return false
		}
		r.Slow = append(r.Slow, d)
	}
	return rows.Err() == nil
}
