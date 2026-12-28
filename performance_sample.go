package main

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"
)

const historyPeriod = 5 * time.Minute

type statementCost struct {
	Shape       string  `json:"shape"`
	Calls       uint64  `json:"calls"`
	MS          float64 `json:"ms"`
	Fingerprint string  `json:"fingerprint,omitempty"`
}

type measurement struct {
	Since  time.Time          `json:"since"`
	At     time.Time          `json:"at"`
	Values map[string]float64 `json:"values"`
	Costs  []statementCost    `json:"costs,omitempty"`
	Issues map[string]string  `json:"issues,omitempty"`
}

// A top list can evict and later reintroduce a digest. Only difference
// adjacent observations of the same engine counter, never display labels.
func statementCounters(rows []liveStatement) map[string]liveStatement {
	out := make(map[string]liveStatement, len(rows))
	for _, row := range rows {
		key := row.key
		if key == "" {
			key = row.SQL
		}
		if key == "" {
			continue
		}
		before := out[key]
		row.Calls += before.Calls
		row.TotalMs += before.TotalMs
		out[key] = row
	}
	return out
}

func difference(prev liveSnapshot, now liveSnapshot) measurement {
	m := measurement{Since: prev.At, At: now.At, Values: now.Values, Issues: now.Issues}
	const window = historyPeriod * 2
	ratesWithin(prev, &now, window)
	if !consecutive(prev, now, window) {
		return m
	}
	baseline := statementCounters(prev.Slow)
	for id, row := range statementCounters(now.Slow) {
		old, ok := baseline[id]
		if !ok || row.Calls <= old.Calls || row.TotalMs < old.TotalMs || row.SQL != old.SQL {
			continue
		}
		m.Costs = append(m.Costs, statementCost{
			Shape: row.SQL, Calls: row.Calls - old.Calls, MS: row.TotalMs - old.TotalMs,
			Fingerprint: slowFingerprint(row.key),
		})
	}
	return m
}

func samplePerformance(parent context.Context, src *source) liveSnapshot {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	snap := src.collectLive(ctx, sampleHistory)
	if snap.Issues["connection"] != "" {
		return snap
	}
	if src.Info.Kind == "kafka" {
		// Kafka has no disk-usage capacity analogue; rates and broker counts
		// are sampled above and stored in history.
		return snap
	}
	if src.Info.Kind == "rabbitmq" || src.Info.Kind == "rocketmq" {
		return snap
	}
	if src.Info.Kind == "mongodb" {
		if v, ok := snap.Values["dataBytes"]; ok && v >= 0 {
			snap.Values["capacity"] = v
		} else {
			snap.Issues["capacity"] = "无法读取数据占用，请检查统计权限和采样耗时"
		}
		return snap
	}
	if src.Info.Kind == "elasticsearch" {
		if v, ok := snap.Values["storeBytes"]; ok && v >= 0 {
			snap.Values["capacity"] = v
		} else {
			snap.Issues["capacity"] = "无法读取空间占用，请检查统计权限和采样耗时"
		}
		return snap
	}
	var size sql.NullFloat64
	var query string
	switch src.Info.Kind {
	case "mysql":
		query = "SELECT SUM(DATA_LENGTH+INDEX_LENGTH) AS dd_live_size FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE'"
	case "postgres":
		query = "/*datadeck:live*/ SELECT pg_catalog.pg_database_size(pg_catalog.current_database())"
	case "sqlite":
		query = "SELECT page_count*page_size FROM pragma_page_count,pragma_page_size"
	case "redis":
		size.Float64, size.Valid = snap.Values["memory"]
	case "clickhouse":
		query = "SELECT coalesce(sum(bytes_on_disk),0) FROM system.parts WHERE active AND database = currentDatabase()"
	case "doris":
		// Doris leaves INDEX_LENGTH NULL, so SUM(DATA_LENGTH+INDEX_LENGTH) is NULL.
		query = "SELECT COALESCE(SUM(COALESCE(DATA_LENGTH,0)+COALESCE(INDEX_LENGTH,0)),0) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE'"
	}
	if query != "" && src.db.QueryRowContext(ctx, query).Scan(&size) != nil {
		size.Valid = false
	}
	if size.Valid && size.Float64 >= 0 {
		snap.Values["capacity"] = size.Float64
	} else {
		snap.Issues["capacity"] = "无法读取空间占用，请检查统计权限和采样耗时"
	}
	if src.Info.Kind == "postgres" || src.Info.Kind == "mysql" {
		if rows, err := transactions(ctx, src, false); err != nil {
			snap.Issues["transactions"] = err.Error()
		} else {
			snap.Values["longTx"] = 0
			snap.Values["oldestTx"] = 0
			for _, row := range rows {
				if row.Seconds >= 60 {
					snap.Values["longTx"]++
				}
				snap.Values["oldestTx"] = math.Max(snap.Values["oldestTx"], row.Seconds)
			}
			if len(rows) > 100 {
				snap.Issues["transactions"] = "事务超过 100 条，长事务数是下限"
			}
		}
	}
	return snap
}

type openTransaction struct {
	ID      string  `json:"id"`
	Seconds float64 `json:"seconds"`
	State   string  `json:"state"`
	Shape   string  `json:"shape,omitempty"`
}

// Use transaction start time, not query start or idle time. Background
// samples do not request SQL text or retain backend IDs.
func transactions(ctx context.Context, src *source, details bool) ([]openTransaction, error) {
	var query string
	projection := "''"
	var unavailable error
	switch src.Info.Kind {
	case "mysql":
		if details {
			projection = "LEFT(COALESCE(trx_query,''),2048)"
		}
		query = `SELECT trx_mysql_thread_id AS dd_live_transaction, GREATEST(0,TIMESTAMPDIFF(SECOND,trx_started,NOW())),
   trx_state, ` + projection + ` FROM information_schema.innodb_trx
   WHERE trx_mysql_thread_id <> CONNECTION_ID() ORDER BY trx_started,trx_mysql_thread_id LIMIT 101`
		unavailable = errors.New("无法读取实例 InnoDB 事务，请检查 PROCESS 权限或查询超时")
	case "postgres":
		unavailable = errors.New("当前库事务不可见，请检查 pg_read_all_stats、track_activities 和采集超时")
		var visible bool
		if err := src.db.QueryRowContext(ctx, `/*datadeck:live*/ SELECT pg_catalog.pg_has_role(current_user,'pg_read_all_stats','USAGE')
    AND pg_catalog.current_setting('track_activities')::boolean AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_stat_activity WHERE datname=pg_catalog.current_database() AND backend_type='client backend' AND (state IS NULL OR state='disabled'))`).Scan(&visible); err != nil || !visible {
			return nil, unavailable
		}
		if details {
			projection = "pg_catalog.left(COALESCE(query,''),2048)"
		}
		query = `/*datadeck:live*/ SELECT pid::text,GREATEST(0,EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()-xact_start))::float8,
    state, ` + projection + ` FROM pg_catalog.pg_stat_activity WHERE datname=pg_catalog.current_database()
    AND backend_type='client backend' AND pid<>pg_catalog.pg_backend_pid() AND xact_start IS NOT NULL
    ORDER BY xact_start,pid LIMIT 101`
	default:
		return nil, errors.New("当前引擎不提供事务诊断")
	}
	rows, err := src.db.QueryContext(ctx, query)
	if err != nil {
		return nil, unavailable
	}
	defer rows.Close()
	out := []openTransaction{}
	for rows.Next() {
		var tx openTransaction
		var raw string
		if rows.Scan(&tx.ID, &tx.Seconds, &tx.State, &raw) != nil {
			return nil, unavailable
		}
		if details {
			tx.Shape = liveSQL(src.Info.Kind, raw)
		}
		out = append(out, tx)
	}
	if rows.Err() != nil {
		return nil, unavailable
	}
	return out, nil
}
