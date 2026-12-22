package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

type selection struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Cursor    string `json:"cursor,omitempty"`
}
type syncSpec struct {
	Name          string      `json:"name"`
	Source        string      `json:"source"`
	Target        string      `json:"target"`
	Tables        []selection `json:"tables"`
	Mode          string      `json:"mode"`
	Schedule      schedule    `json:"schedule"`
	MaxRetries    int         `json:"maxRetries"`
	RetryDelay    int         `json:"retryDelay"`
	NotifyFailure bool        `json:"notifyFailure"`
}
type copyPlan struct {
	From   table
	To     table
	Cursor string
	Key    string
	Strict bool
}

func identifier(kind, name string) string {
	q := "\""
	if kind == "mysql" {
		q = string(rune(96))
	}
	return q + strings.ReplaceAll(name, q, q+q) + q
}
func qualified(kind string, t table) string {
	name := identifier(kind, t.Name)
	if t.Namespace != "" {
		name = identifier(kind, t.Namespace) + "." + name
	}
	return name
}
func tableKey(ns, name string) string { return ns + "\x00" + name }
func tableTitle(ns, name string) string {
	if ns == "" {
		return name
	}
	return ns + "." + name
}

func typeFamily(typ string) string {
	t := strings.ToLower(typ)
	base, _, _ := strings.Cut(t, "(")
	base, _, _ = strings.Cut(base, " ")
	switch base {
	case "smallint", "int", "mediumint", "tinyint", "bigint", "integer", "int2", "int4", "int8":
		return "int"
	case "date", "timestamp", "datetime", "timestamptz":
		return "date"
	case "char", "character", "varchar", "text", "mediumtext", "tinytext", "longtext":
		return "text"
	case "bytea", "blob", "binary", "varbinary", "tinyblob", "mediumblob", "longblob":
		return "binary"
	case "decimal", "numeric":
		return "decimal"
	case "float", "real", "double":
		return "float"
	}
	return t
}
func isSQL(s *source) bool {
	return s != nil && s.db != nil && (s.Info.Kind == "mysql" || s.Info.Kind == "postgres" || s.Info.Kind == "sqlite")
}
func validReadPair(src, dst *source) error {
	if !isSQL(src) || !isSQL(dst) {
		return errors.New("请连接两个 SQL 数据库")
	}
	if src == dst || src.Info.ID == dst.Info.ID || src.endpoint != "" && src.endpoint == dst.endpoint {
		return errors.New("源库和目标库不能是同一个数据库")
	}
	if src.Info.SyncOnly || src.Info.Demo != dst.Info.Demo || dst.Info.Demo && (!dst.Info.SyncOnly || dst.writer == nil) {
		return errors.New("示例库只能同步到专用的 sync_demo")
	}
	return nil
}

func validPair(src, dst *source) error {
	if err := validReadPair(src, dst); err != nil {
		return err
	}
	if dst.Info.Environment == "prod" || !dst.Info.Writable && !dst.Info.SyncOnly {
		return errors.New("目标连接只读，请使用获授权的可写连接")
	}
	return nil
}

// Compare server identity too, so aliases to the same database cannot cause self-copies.
func checkServers(ctx context.Context, src, dst *source) error {
	if src.Info.Kind != dst.Info.Kind || src.Info.Demo {
		return nil
	}
	var stmt string
	switch src.Info.Kind {
	case "mysql":
		stmt = "SELECT CONCAT(@@server_uuid,':',DATABASE())"
	case "postgres":
		stmt = "SELECT concat(inet_server_addr(),':',inet_server_port(),':',current_database(),':',pg_postmaster_start_time()::text)"
	default:
		return nil
	}
	var a, b string
	if err := src.db.QueryRowContext(ctx, stmt).Scan(&a); err != nil {
		return syncFailure("无法验证源库身份", err)
	}
	if err := dst.db.QueryRowContext(ctx, stmt).Scan(&b); err != nil {
		return syncFailure("无法验证目标库身份", err)
	}
	if a == b {
		return errors.New("两个连接指向同一数据库，已拒绝同步")
	}
	return nil
}

func loadTables(ctx context.Context, s *source) (map[string]table, error) {
	list, err := s.schema(ctx)
	if err != nil {
		return nil, syncFailure("无法获取库表结构，请检查连接和权限", err)
	}
	m := make(map[string]table, len(list))
	for _, t := range list {
		if !t.View {
			m[tableKey(t.Namespace, t.Name)] = t
		}
	}
	return m, nil
}

func targetNamespace(from string, dst *source) string {
	if dst.Info.Kind != "postgres" {
		return ""
	}
	if from == "" {
		return "public"
	}
	return from
}

func compatibleColumn(from, to string) bool {
	if typeFamily(from) == typeFamily(to) {
		return true
	}
	switch strings.ToLower(from) {
	case "boolean":
		return strings.HasPrefix(to, "tinyint(1)")
	case "uuid":
		return to == "char(36)"
	case "jsonb":
		return to == "json"
	}
	return false
}

func planSync(ctx context.Context, src, dst *source, spec syncSpec) ([]copyPlan, string, error) {
	if err := validPair(src, dst); err != nil {
		return nil, "", err
	}
	if spec.Mode != "full" && spec.Mode != "incremental" {
		return nil, "", errors.New("请选择全量或增量同步")
	}
	if len(spec.Tables) < 1 || len(spec.Tables) > 100 {
		return nil, "", errors.New("每个任务请选择 1 至 100 张表")
	}
	if err := checkServers(ctx, src, dst); err != nil {
		return nil, "", err
	}
	from, err := loadTables(ctx, src)
	if err != nil {
		return nil, "", err
	}
	to, err := loadTables(ctx, dst)
	if err != nil {
		return nil, "", err
	}
	var plans []copyPlan
	seen := map[string]bool{}
	for _, item := range spec.Tables {
		t, ok := from[tableKey(item.Namespace, item.Name)]
		if !ok {
			return nil, "", errors.New("找不到所选源表，请刷新后重新选择")
		}
		ns := targetNamespace(item.Namespace, dst)
		k := tableKey(ns, t.Name)
		if seen[k] {
			return nil, "", errors.New("多个源表不能指向同一目标表")
		}
		seen[k] = true
		target, ok := to[k]
		if !ok {
			return nil, "", fmt.Errorf("目标表 %s 缺失，请先预览并确认建表", tableTitle(ns, t.Name))
		}
		p := copyPlan{From: t, To: target, Cursor: item.Cursor}
		if err = validatePlan(ctx, dst, &p, spec.Mode); err != nil {
			return nil, "", fmt.Errorf("%s：%w", tableTitle(t.Namespace, t.Name), err)
		}
		plans = append(plans, p)
	}
	raw, _ := json.Marshal(plans)
	return plans, fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}

func validatePlan(ctx context.Context, dst *source, p *copyPlan, mode string) error {
	if dst.Info.Kind == "mysql" && p.To.Engine != "InnoDB" {
		return errors.New("目标表必须使用 InnoDB")
	}
	if dst.Info.Kind == "postgres" && p.To.Engine != "r" && p.To.Engine != "p" {
		return errors.New("仅支持普通表和分区表")
	}
	if len(p.From.Fields) == 0 || len(p.From.Fields) != len(p.To.Fields) || len(p.From.Fields) > 512 {
		return errors.New("两端字段数量不一致或超过 512 列")
	}
	fields := map[string]field{}
	for _, f := range p.To.Fields {
		fields[f.Name] = f
	}
	var pk []string
	cursorType := ""
	for _, f := range p.From.Fields {
		d, ok := fields[f.Name]
		if !ok || !compatibleColumn(f.Type, d.Type) {
			return fmt.Errorf("字段 %s 缺失或类型不兼容", f.Name)
		}
		if d.Generated {
			return fmt.Errorf("目标列 %s 为生成列或强制自增列", f.Name)
		}
		if mode == "incremental" && d.Primary != f.Primary {
			return errors.New("源表和目标表的主键不一致")
		}
		if f.Primary {
			pk = append(pk, f.Name)
		}
		if f.Name == p.Cursor {
			cursorType = typeFamily(f.Type)
		}
	}
	if mode == "incremental" {
		if len(pk) == 0 {
			return errors.New("增量同步需要主键")
		}
		if !slices.Contains([]string{"int", "date"}, cursorType) {
			return errors.New("游标必须是整数、日期或时间字段")
		}
		p.Strict = len(pk) == 1 && pk[0] == p.Cursor && cursorType == "int"
		p.Key = tableKey(p.From.Namespace, p.From.Name)
	} else if p.Cursor != "" {
		return errors.New("全量同步不应配置游标")
	}
	return checkEffects(ctx, dst, p.To, mode)
}

// Refuse operations with implicit writes to other tables.
func checkEffects(ctx context.Context, dst *source, t table, mode string) error {
	var unsafe bool
	var err error
	switch dst.Info.Kind {
	case "mysql":
		err = dst.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.triggers WHERE event_object_schema=DATABASE() AND event_object_table=?)
			OR (? AND EXISTS(SELECT 1 FROM information_schema.referential_constraints
			WHERE unique_constraint_schema=DATABASE() AND referenced_table_name=? AND delete_rule IN ('CASCADE','SET NULL','SET DEFAULT')))`, t.Name, mode == "full", t.Name).Scan(&unsafe)
	case "postgres":
		err = dst.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=$1::regclass AND NOT tgisinternal AND tgenabled<>'D')
			OR ($2 AND EXISTS(SELECT 1 FROM pg_constraint WHERE confrelid=$1::regclass AND confdeltype IN ('c','n','d')))`, qualified("postgres", t), mode == "full").Scan(&unsafe)
	}
	if err != nil {
		return syncFailure("无法检查目标表触发器或外键", err)
	}
	if unsafe {
		return errors.New("目标表有触发器或级联删除，已停止以避免影响其他表")
	}
	return nil
}
