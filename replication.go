package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Never expose upstream addresses, channel names, user names or error texts.
type replicaStatus struct {
	Role      string `json:"role"`
	Channels  int    `json:"channels"`
	Streaming int    `json:"streaming"`
	Seconds   *int64 `json:"seconds,omitempty"`
	Bytes     *int64 `json:"bytes,omitempty"`
	Unknown   int    `json:"unknown,omitempty"`
}

var replicaUnavailable = errors.New("复制状态不可用，请检查监控权限、版本与超时")

func readReplica(parent context.Context, kind string, db *sql.DB) (replicaStatus, error) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	if kind == "mysql" {
		return mysqlReplica(ctx, db)
	}
	var standby, stats bool
	if db.QueryRowContext(ctx, `SELECT pg_catalog.pg_is_in_recovery(),pg_catalog.pg_has_role(current_user,'pg_read_all_stats','USAGE')`).Scan(&standby, &stats) != nil || !stats {
		return replicaStatus{}, replicaUnavailable
	}
	if standby {
		r := replicaStatus{Role: "standby"}
		var positionsKnown bool
		err := db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER (WHERE status='streaming'),
 GREATEST(0,pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_last_wal_receive_lsn(),pg_catalog.pg_last_wal_replay_lsn()))::bigint,
 pg_catalog.pg_last_wal_receive_lsn() IS NOT NULL AND pg_catalog.pg_last_wal_replay_lsn() IS NOT NULL
 FROM pg_catalog.pg_stat_wal_receiver`).Scan(&r.Channels, &r.Streaming, &r.Bytes, &positionsKnown)
		if err != nil {
			return replicaStatus{}, replicaUnavailable
		}
		if !positionsKnown {
			r.Bytes = nil
		}
		return r, nil
	}
	r := replicaStatus{Role: "primary"}
	err := db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER (WHERE state='streaming'),
 CEIL(MAX(EXTRACT(EPOCH FROM replay_lag)))::bigint,
 MAX(pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(),replay_lsn))::bigint,
 count(*) FILTER (WHERE replay_lsn IS NULL OR replay_lag IS NULL)
 FROM pg_catalog.pg_stat_replication`).Scan(&r.Channels, &r.Streaming, &r.Seconds, &r.Bytes, &r.Unknown)
	if err != nil {
		return replicaStatus{}, replicaUnavailable
	}
	return r, nil
}

type ignoredStatus struct{}

func (ignoredStatus) Scan(any) error { return nil }
func mysqlReplica(ctx context.Context, db *sql.DB) (replicaStatus, error) {
	r := replicaStatus{Role: "replica"}
	rows, err := db.QueryContext(ctx, "SHOW REPLICA STATUS")
	if err != nil {
		return r, replicaUnavailable
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return r, replicaUnavailable
	}
	var ioRunning, sqlRunning sql.NullString
	var secs sql.NullInt64
	dest := make([]any, len(cols))
	for i, c := range cols {
		switch c {
		case "Replica_IO_Running":
			dest[i] = &ioRunning
		case "Replica_SQL_Running":
			dest[i] = &sqlRunning
		case "Seconds_Behind_Source":
			dest[i] = &secs
		default:
			dest[i] = ignoredStatus{}
		}
	}
	for rows.Next() {
		if rows.Scan(dest...) != nil || !ioRunning.Valid || !sqlRunning.Valid {
			return r, replicaUnavailable
		}
		r.Channels++
		if ioRunning.String == "Yes" && sqlRunning.String == "Yes" {
			r.Streaming++
		}
		if !secs.Valid || secs.Int64 < 0 {
			r.Unknown++
		} else if r.Seconds == nil || secs.Int64 > *r.Seconds {
			v := secs.Int64
			r.Seconds = &v
		}
	}
	if rows.Err() != nil {
		return r, replicaUnavailable
	}
	return r, nil
}

func (r *inspectionReport) inspectReplica(ctx context.Context, db *sql.DB) {
	state, err := readReplica(ctx, r.Kind, db)
	if err != nil {
		r.unavailable("复制状态", "MySQL 需要 REPLICATION CLIENT，PostgreSQL 需要完整统计权限")
		return
	}
	r.Replica = &state
	if state.Channels == 0 && state.Role != "standby" {
		r.add("复制状态", "info", "无活动通道", "当前未观察到 MySQL 入站复制或 PostgreSQL 直连副本。可用自动化任务校验预期通道数。")
		return
	}
	status := "ok"
	if state.Streaming == 0 || state.Streaming != state.Channels {
		status = "critical"
	}
	r.add("复制状态", status, fmt.Sprintf("%d / %d 正常", state.Streaming, state.Channels), "MySQL 要求 I/O 与 SQL 线程均正常，PostgreSQL 要求 streaming。")
	if state.Bytes != nil {
		r.add("复制回放积压", "info", fmt.Sprintf("%d 字节", *state.Bytes), "主库按直连副本最大 WAL 差值计算，备库仅统计本地已接收但未回放的 WAL。")
	} else if state.Role == "standby" {
		r.unavailable("复制回放积压", "无法确定接收和回放位置")
	}
	if state.Role == "standby" {
		return
	}
	if state.Seconds == nil || state.Unknown > 0 {
		name := "复制延迟"
		high := state.Seconds != nil && *state.Seconds >= 10
		if high {
			name = "复制延迟覆盖"
		}
		r.add(name, "unavailable", "缺少读数", "部分通道延迟未知，空闲副本也可能没有 replay_lag。")
		if !high {
			return
		}
	}
	seconds := *state.Seconds
	status = "ok"
	if seconds >= 60 {
		status = "critical"
	} else if seconds >= 10 {
		status = "warning"
	}
	r.add("复制延迟", status, fmt.Sprintf("%d 秒", seconds), "可用通道的最大延迟，MySQL 取 Seconds_Behind_Source，PostgreSQL 取 replay_lag。10 秒关注，60 秒优先处理。")
}
