package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

type automationSpec struct {
	Name       string      `json:"name"`
	Kind       string      `json:"kind"`
	Source     string      `json:"source"`
	Target     string      `json:"target,omitempty"`
	Schedule   schedule    `json:"schedule"`
	Notify     bool        `json:"notify"`
	SQL        string      `json:"sql,omitempty"`
	Measure    string      `json:"measure,omitempty"`
	Op         string      `json:"op,omitempty"`
	Limit      float64     `json:"limit"`
	Tables     []selection `json:"tables,omitempty"`
	Role       string      `json:"role,omitempty"`
	Minimum    int         `json:"minimum,omitempty"`
	LagSeconds int64       `json:"lagSeconds,omitempty"`
	BacklogMiB int64       `json:"backlogMiB,omitempty"`
}

type checkRun struct {
	Started  time.Time      `json:"started"`
	Millis   int64          `json:"millis"`
	Trigger  string         `json:"trigger"`
	Status   string         `json:"status"`
	Summary  string         `json:"summary"`
	Tables   []tableCheck   `json:"tables,omitempty"`
	Replica  *replicaStatus `json:"replica,omitempty"`
	Delivery string         `json:"delivery,omitempty"`
}
type tableCheck struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Left    int64  `json:"left"`
	Right   int64  `json:"right"`
	Changed int64  `json:"changed"`
	Missing int64  `json:"missing"`
	Extra   int64  `json:"extra"`
}

var deniedCheckSQL = regexp.MustCompile(`(?i)\b(FOR\s+(KEY\s+)?SHARE|PG_(TRY_)?ADVISORY_\w+|PG_NOTIFY|PG_LOGICAL_EMIT_MESSAGE|PG_SLEEP_\w+|PG_SWITCH_WAL|RELEASE_ALL_LOCKS|SERVICE_GET_\w+|DBLINK_\w+|IS_FREE_LOCK)\b|:=`)

func validateCheckSQL(raw string) error {
	const msg = "定时查询只接受单条 SELECT 或只读 WITH，最多 32 KiB"
	if len(raw) > 32768 || planDenied.MatchString(raw) || deniedCheckSQL.MatchString(raw) {
		return errors.New(msg)
	}
	write, err := classifySQL(raw)
	if write || err != nil {
		return errors.New(msg)
	}
	stmt, err := trimSQLComments(strings.TrimSpace(raw))
	word := strings.ToUpper(firstWord.FindString(stmt))
	if err != nil || word != "SELECT" && word != "WITH" {
		return errors.New(msg)
	}
	return nil
}
func (v automationSpec) validate(a, b *source) error {
	if v.Name == "" || utf8.RuneCountInString(v.Name) > 60 || strings.ContainsAny(v.Name, "\r\n\x00") {
		return errors.New("请输入 1 至 60 字的任务名称")
	}
	if v.Schedule.Type != "daily" && v.Schedule.Type != "interval" {
		return errors.New("请选择每日或固定间隔")
	}
	if _, err := v.Schedule.next(time.Now()); err != nil {
		return err
	}
	if a != nil && a.Info.Kind == "elasticsearch" {
		return errors.New("Elasticsearch 暂不支持自动化检查")
	}
	if a != nil && (a.Info.Kind == "mongodb" || a.Info.Kind == "rabbitmq" || a.Info.Kind == "rocketmq") {
		return errors.New("MongoDB / RabbitMQ / RocketMQ 暂不支持自动化检查")
	}
	if b != nil && b.Info.Kind == "elasticsearch" {
		if v.Kind == "compare" {
			return errors.New("Elasticsearch 暂不支持数据比对")
		}
		return errors.New("Elasticsearch 暂不支持复制监控")
	}
	if b != nil && (b.Info.Kind == "mongodb" || b.Info.Kind == "rabbitmq" || b.Info.Kind == "rocketmq") {
		if v.Kind == "compare" {
			return errors.New("MongoDB / RabbitMQ / RocketMQ 暂不支持数据比对")
		}
		return errors.New("MongoDB / RabbitMQ / RocketMQ 暂不支持复制监控")
	}
	if a == nil || !isSQL(a) && a.Info.Kind != "clickhouse" && a.Info.Kind != "doris" {
		if a != nil && a.Info.Kind == "kafka" {
			return errors.New("Kafka 暂不支持自动化检查")
		}
		return errors.New("请先连接 SQL 数据源")
	}
	// ClickHouse connections support SQL checks only. Data comparison needs a
	// repeatable-read snapshot and replication monitoring assumes MySQL or
	// PostgreSQL roles, neither of which exists on ClickHouse.
	if a.Info.Kind == "clickhouse" || b != nil && b.Info.Kind == "clickhouse" {
		if v.Kind == "compare" {
			return errors.New("ClickHouse 暂不支持数据比对")
		}
	}
	if a.Info.Kind == "clickhouse" && v.Kind == "replication" {
		return errors.New("ClickHouse 暂不支持复制监控")
	}
	// SelectDB / Doris follows the same restricted model: SQL checks only.
	if a.Info.Kind == "doris" || b != nil && b.Info.Kind == "doris" {
		if v.Kind == "compare" {
			return errors.New("SelectDB / Doris 暂不支持数据比对")
		}
	}
	if a.Info.Kind == "doris" && v.Kind == "replication" {
		return errors.New("SelectDB / Doris 暂不支持复制监控")
	}
	if v.Kind != "sql" && v.SQL != "" || v.Kind != "compare" && (v.Target != "" || len(v.Tables) > 0) {
		return errors.New("任务参数与类型不一致")
	}
	switch v.Kind {
	case "sql":
		if v.Measure != "rows" && v.Measure != "scalar" || v.Op != ">" && v.Op != "<" && v.Op != ">=" && v.Op != "<=" || math.IsInf(v.Limit, 0) || math.IsNaN(v.Limit) {
			return errors.New("请检查 SQL 结果判断条件")
		}
		return validateCheckSQL(v.SQL)
	case "compare":
		if err := validReadPair(a, b); err != nil {
			return err
		}
		if len(v.Tables) < 1 || len(v.Tables) > 20 {
			return errors.New("每个计划请选择 1 至 20 张同名表")
		}
		seen := map[selection]bool{}
		for _, t := range v.Tables {
			if t.Name == "" || len(t.Name)+len(t.Namespace) > 512 || t.Cursor != "" || seen[t] || strings.ContainsAny(t.Name+t.Namespace, "\x00\r\n") {
				return errors.New("无效或重复的表")
			}
			seen[t] = true
		}
	case "replication":
		if !(a.Info.Kind == "mysql" && v.Role == "replica" || a.Info.Kind == "postgres" && (v.Role == "primary" || v.Role == "standby")) {
			return errors.New("连接与预期复制角色不匹配")
		}
		if v.Minimum < 1 || v.Minimum > 1024 || v.Role == "standby" && v.Minimum != 1 || v.LagSeconds < 1 || v.LagSeconds > 86400 || v.BacklogMiB < 1 || v.BacklogMiB > 1<<30 {
			return errors.New("请检查通道数、延迟和 WAL 积压阈值")
		}
	default:
		return errors.New("无效的自动化类型")
	}
	return nil
}

func checkQuery(ctx context.Context, src *source, v automationSpec) (string, string) {
	if validateCheckSQL(v.SQL) != nil {
		return "failed", "查询未通过只读检查"
	}
	var value float64
	label := "返回行数"
	err := src.withRows(ctx, v.SQL, func(rows *sql.Rows) error {
		if v.Measure == "scalar" {
			label = "单值"
			cols, err := rows.Columns()
			if err != nil || len(cols) != 1 || !rows.Next() || rows.Scan(&value) != nil || !finiteCheck(value) || rows.Next() {
				return errors.New("需要单个数值")
			}
		} else {
			for rows.Next() {
				value++
				if value > 10000 {
					return errors.New("超过 10000 行")
				}
			}
		}
		return rows.Err()
	})
	if err != nil {
		if v.Measure == "scalar" {
			return "failed", "查询失败或结果不是单行单列有限数值，请检查 SQL、权限和空值"
		}
		return "failed", "查询失败或超过 10000 行，请检查权限或使用 COUNT(*) 单值检查"
	}
	status := "ok"
	if (alertConfig{Op: v.Op, Threshold: v.Limit}).matches(value) {
		status = "issue"
	}
	return status, fmt.Sprintf("%s %g，异常条件 %s %g", label, value, v.Op, v.Limit)
}
func finiteCheck(v float64) bool { return !math.IsInf(v, 0) && !math.IsNaN(v) }

func (r *checkRun) compare(ctx context.Context, a, b *source, tables []selection) {
	var different, failed int
	for _, sel := range tables {
		item := tableCheck{Name: tableTitle(sel.Namespace, sel.Name), Status: "failed"}
		p, err := openComparison(ctx, a, b, sel)
		if err == nil {
			p.summaryOnly = true
			data, scanErr := p.scan(ctx, nil)
			if scanErr == nil {
				item.Left, item.Right = data.SourceRows, data.TargetRows
				item.Changed, item.Missing, item.Extra = data.Changed, data.Missing, data.Extra
				switch {
				case data.DataError != "":
					item.Status = "incomplete"
				case data.Changed+data.Missing+data.Extra > 0:
					item.Status = "issue"
					different++
				default:
					item.Status = "ok"
				}
			}
		}
		if item.Status == "incomplete" || item.Status == "failed" {
			failed++
		}
		r.Tables = append(r.Tables, item)
	}
	r.Status = "ok"
	if different > 0 {
		r.Status = "issue"
	}
	if failed > 0 {
		r.Status = "failed"
	}
	r.Summary = fmt.Sprintf("共 %d 张表，%d 张有差异，%d 张未完整核验", len(tables), different, failed)
}

func (s replicaStatus) evaluate(v automationSpec) (string, string) {
	switch {
	case s.Role != v.Role:
		return "issue", "实际角色与预期不符"
	case s.Channels < v.Minimum:
		return "issue", "复制通道数低于预期"
	case s.Streaming != s.Channels:
		return "issue", "存在未正常运行的复制线程或非 streaming 链路"
	case s.Seconds != nil && *s.Seconds >= v.LagSeconds:
		return "issue", "复制延迟达到阈值"
	case s.Bytes != nil && *s.Bytes >= v.BacklogMiB*(1<<20):
		return "issue", "WAL 积压达到阈值"
	case s.Role != "replica" && s.Bytes == nil:
		return "failed", "WAL 积压不可用"
	case s.Role != "standby" && (s.Seconds == nil || s.Unknown > 0):
		return "failed", "延迟读数不完整，空闲时 replay_lag 也可能为空"
	default:
		return "ok", "复制链路正常，已采集指标未达到阈值"
	}
}

func runCheck(ctx context.Context, v automationSpec, a, b *source, trigger string) checkRun {
	r := checkRun{Started: time.Now(), Trigger: trigger}
	switch v.Kind {
	case "sql":
		r.Status, r.Summary = checkQuery(ctx, a, v)
	case "compare":
		r.compare(ctx, a, b, v.Tables)
	case "replication":
		status, err := readReplica(ctx, a.Info.Kind, a.db)
		if err != nil {
			r.Status, r.Summary = "failed", replicaUnavailable.Error()
		} else {
			r.Replica = &status
			r.Status, r.Summary = status.evaluate(v)
		}
	}
	if ctx.Err() != nil {
		r.Status, r.Summary = "failed", "执行超时或已取消，结果不完整"
	}
	r.Millis = max(1, time.Since(r.Started).Milliseconds())
	return r
}
