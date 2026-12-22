package main

import (
	"context"
	"database/sql"
)

// pg_stat_activity is cached per transaction. Keep counts and session details
// on one read-only connection and never count the sampler's own backend.
// The shared live service redacts SQL before caching or returning a snapshot.
func samplePostgres(ctx context.Context, src *source, r *liveSnapshot) {
	unavailable := func(reason string) {
		for _, key := range []string{"metrics", "sessions", "locks", "slow"} {
			r.Issues[key] = reason
		}
	}
	tx, err := src.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		unavailable("无法开启只读采集事务，请检查连接和超时")
		return
	}
	// A successful read-only sample counts as one normal transaction, not
	// a synthetic rollback in pg_stat_database.
	defer tx.Commit()
	var stats, counts, activities, hidden, lockAccess bool
	var connections, capacity, active, waiting, slow, hit, read float64
	var commit, rollback, deadlocks uint64
	var schema sql.NullString
	err = tx.QueryRowContext(ctx, `/*datadeck:live*/ SELECT
		pg_catalog.pg_has_role(current_user,'pg_read_all_stats','USAGE'),
		pg_catalog.current_setting('track_counts')::boolean,
		pg_catalog.current_setting('track_activities')::boolean,
		pg_catalog.has_table_privilege('pg_catalog.pg_locks','SELECT') AND
			pg_catalog.has_function_privilege('pg_catalog.pg_blocking_pids(integer)','EXECUTE'),
		pg_catalog.current_setting('max_connections')::int,
		a.connections, a.active, a.waiting, a.slow, a.hidden,
		d.xact_commit, d.xact_rollback, d.deadlocks, d.blks_hit, d.blks_read,
		pg_catalog.pg_postmaster_start_time()::text || '/' || COALESCE(d.stats_reset::text,''),
		(SELECT n.nspname FROM pg_catalog.pg_extension e
		 JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='pg_stat_statements')
	FROM pg_catalog.pg_stat_database d CROSS JOIN (
		SELECT COUNT(*) AS connections,
			COUNT(*) FILTER (WHERE datname=pg_catalog.current_database() AND state='active') AS active,
			COUNT(*) FILTER (WHERE datname=pg_catalog.current_database() AND wait_event_type='Lock') AS waiting,
			COUNT(*) FILTER (WHERE datname=pg_catalog.current_database() AND state='active'
				AND query_start<=pg_catalog.now()-interval '5 seconds') AS slow,
			COUNT(*) FILTER (WHERE datname=pg_catalog.current_database()
				AND (state IS NULL OR state='disabled'))>0 AS hidden
		FROM pg_catalog.pg_stat_activity
		WHERE backend_type='client backend' AND pid<>pg_catalog.pg_backend_pid()
	) a WHERE d.datname=pg_catalog.current_database()`).Scan(
		&stats, &counts, &activities, &lockAccess, &capacity, &connections, &active, &waiting, &slow, &hidden,
		&commit, &rollback, &deadlocks, &hit, &read, &r.Epoch, &schema)
	if err != nil {
		unavailable("无法读取 PostgreSQL 统计视图，请检查权限、版本或采集超时")
		return
	}
	r.Values["maxConnections"] = capacity
	if counts {
		r.Counters["tps"] = commit + rollback
		r.Values["deadlocks"] = float64(deadlocks)
		if hit+read > 0 {
			r.Values["cacheHit"] = 100 * hit / (hit + read)
		}
	} else {
		r.Issues["metrics"] = "未开启 track_counts，事务速率和缓存命中率不可用。"
	}
	if !stats {
		const issue = "缺少 pg_read_all_stats 权限，无法完整查看其他会话。"
		r.Issues["metrics"] += issue
		r.Issues["sessions"], r.Issues["locks"], r.Issues["slow"] = issue, issue, issue
		return
	}
	r.Values["connections"] = connections
	if !activities || hidden {
		const issue = "部分会话未开启 track_activities，无法完整采集当前活动。"
		r.Issues["metrics"] += issue
		r.Issues["sessions"], r.Issues["locks"] = issue, issue
	} else {
		r.Values["active"], r.Values["waiting"], r.Values["slowActive"] = active, waiting, slow
		if r.mode == sampleSummary {
			return
		}
		if r.mode == sampleInteractive {
			pgLiveSessions(ctx, tx, r)
			// pg_blocking_pids briefly acquires exclusive access to lock manager
			// state. Query only known waiters and skip pg_locks when idle.
			if !lockAccess {
				r.Issues["locks"] = "读取锁链需要 pg_locks 和 pg_blocking_pids 权限。"
			} else if waiting > 0 {
				pgLiveLocks(ctx, tx, r, waiting)
			}
		}
	}
	if r.mode == sampleSummary {
		return
	}
	if !schema.Valid {
		r.Issues["slow"] = "当前库未安装 pg_stat_statements，无法获取累计耗时排行。"
		return
	}
	pgLiveStatements(ctx, tx, r, schema.String)
}

func pgLiveSessions(ctx context.Context, tx *sql.Tx, r *liveSnapshot) {
	const unavailable = "会话详情采集失败，请检查权限或超时"
	rows, err := tx.QueryContext(ctx, `/*datadeck:live*/ SELECT pid::text, state,
		COALESCE(wait_event_type || '/' || wait_event,''),
		CASE WHEN state='active' THEN EXTRACT(EPOCH FROM pg_catalog.now()-query_start)
			ELSE EXTRACT(EPOCH FROM pg_catalog.now()-state_change) END::float8 AS seconds,
		pg_catalog.left(COALESCE(query,''),2048)
	FROM pg_catalog.pg_stat_activity
	WHERE datname=pg_catalog.current_database() AND pid<>pg_catalog.pg_backend_pid()
		AND backend_type='client backend' AND state IN ('active','idle in transaction','idle in transaction (aborted)')
	ORDER BY (wait_event_type='Lock') DESC NULLS LAST, seconds DESC NULLS LAST, pid LIMIT 101`)
	if err != nil {
		r.Issues["sessions"] = unavailable
		return
	}
	defer rows.Close()
	for rows.Next() {
		if len(r.Sessions) == 100 {
			r.Issues["sessions"] = "仅展示前 100 个会话，优先显示等待锁的会话。"
			break
		}
		var s liveSession
		var elapsed sql.NullFloat64
		if rows.Scan(&s.ID, &s.State, &s.Wait, &elapsed, &s.SQL) != nil {
			r.Issues["sessions"] = unavailable
			return
		}
		s.Seconds = -1
		if elapsed.Valid {
			s.Seconds = max(elapsed.Float64, 0)
		}
		r.Sessions = append(r.Sessions, s)
	}
	if rows.Err() != nil {
		r.Issues["sessions"] = unavailable
	}
}

func pgLiveLocks(ctx context.Context, tx *sql.Tx, r *liveSnapshot, waiting float64) {
	const unavailable = "锁链采集失败，请检查 pg_locks、pg_blocking_pids 权限、版本或超时"
	rows, err := tx.QueryContext(ctx, `/*datadeck:live*/ WITH waiters AS MATERIALIZED (
		SELECT pid, wait_event FROM pg_catalog.pg_stat_activity
		WHERE datname=pg_catalog.current_database() AND pid<>pg_catalog.pg_backend_pid()
			AND backend_type='client backend' AND wait_event_type='Lock'
		ORDER BY query_start, pid LIMIT 100
	)
	SELECT w.pid::text, b.blocker::text,
		EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()-l.waitstart)::float8 AS seconds,
		COALESCE(l.locktype || ' / ' || l.mode, w.wait_event, 'Lock')
	FROM waiters w
	CROSS JOIN LATERAL (SELECT DISTINCT pg_catalog.unnest(pg_catalog.pg_blocking_pids(w.pid)) AS blocker) b
	LEFT JOIN pg_catalog.pg_locks l ON l.pid=w.pid AND NOT l.granted
	WHERE b.blocker<>w.pid
	ORDER BY l.waitstart, w.pid, b.blocker LIMIT 101`)
	if err != nil {
		r.Issues["locks"] = unavailable
		return
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		if len(r.Locks) == 100 {
			r.Issues["locks"] = "仅展示前 100 个阻塞关系，链路可能不完整。"
			return
		}
		var lock liveLock
		var elapsed sql.NullFloat64
		if rows.Scan(&lock.Waiting, &lock.Blocking, &elapsed, &lock.Resource) != nil {
			r.Issues["locks"] = unavailable
			return
		}
		lock.Seconds = -1
		if elapsed.Valid {
			lock.Seconds = max(elapsed.Float64, 0)
		}
		if lock.Blocking == "0" {
			r.Issues["locks"] = "阻塞方 PID 0 代表已准备的两阶段事务。"
		}
		seen[lock.Waiting] = true
		r.Locks = append(r.Locks, lock)
	}
	if rows.Err() != nil {
		r.Issues["locks"] = unavailable
	} else if float64(len(seen)) < waiting {
		r.Issues["locks"] += "部分锁等待已变化或超出采集上限，链路可能不完整。"
	}
}

func pgLiveStatements(ctx context.Context, tx *sql.Tx, r *liveSnapshot, schema string) {
	// The extension need not be in public. Only use its catalog namespace.
	// Calls in an evicting top list cannot be used as a monotonic QPS counter.
	const unavailable = "无法读取 pg_stat_statements，请检查扩展预加载、版本、权限或超时"
	rows, err := tx.QueryContext(ctx, `/*datadeck:live*/ SELECT pg_catalog.left(query,2048),
		calls, mean_exec_time, max_exec_time, total_exec_time, userid::text || '/' || COALESCE(queryid::text,'')
	FROM `+identifier("postgres", schema)+`.pg_stat_statements
	WHERE dbid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
		AND toplevel AND calls>0 AND query IS NOT NULL AND query NOT LIKE '/*datadeck:live*/%'
		AND query !~* '^(BEGIN|ROLLBACK|COMMIT)([ ;]|$)'
	ORDER BY mean_exec_time DESC, total_exec_time DESC, queryid LIMIT 21`)
	if err != nil {
		r.Issues["slow"] = unavailable
		return
	}
	defer rows.Close()
	for rows.Next() {
		if len(r.Slow) == 20 {
			r.Issues["slow"] = "仅展示平均执行耗时最高的 20 条记录。"
			return
		}
		var s liveStatement
		if rows.Scan(&s.SQL, &s.Calls, &s.AvgMs, &s.MaxMs, &s.TotalMs, &s.key) != nil {
			r.Issues["slow"] = unavailable
			return
		}
		r.Slow = append(r.Slow, s)
	}
	if rows.Err() != nil {
		r.Issues["slow"] = unavailable
	}
}
