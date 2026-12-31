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

	target     []syncTargetColumn
	sourceKind string // runtime-only dialect for cross-engine type checks
}

func identifier(kind, name string) string {
	q := "\""
	if kind == "mysql" || kind == "doris" {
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

// unwrapClickHouseWrapper removes one Nullable(...) or LowCardinality(...)
// wrapper when it spans the whole type string.
func unwrapClickHouseWrapper(t, prefix string) (string, bool) {
	if !strings.HasPrefix(t, prefix) || !strings.HasSuffix(t, ")") {
		return "", false
	}
	depth := 0
	for i := len(prefix) - 1; i < len(t); i++ {
		switch t[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				if i != len(t)-1 {
					return "", false
				}
				return strings.TrimSpace(t[len(prefix) : len(t)-1]), true
			}
		}
	}
	return "", false
}

// clickHouseTypeBase lowercases a column type and strips ClickHouse
// Nullable/LowCardinality wrappers. Other engines' type names pass through
// unchanged apart from lowercasing.
func clickHouseTypeBase(typ string) string {
	t := strings.ToLower(strings.TrimSpace(typ))
	for {
		inner, ok := unwrapClickHouseWrapper(t, "nullable(")
		if !ok {
			inner, ok = unwrapClickHouseWrapper(t, "lowcardinality(")
		}
		if !ok {
			return t
		}
		t = inner
	}
}

func typeFamily(typ string) string {
	t := clickHouseTypeBase(typ)
	base, _, _ := strings.Cut(t, "(")
	base, _, _ = strings.Cut(base, " ")
	switch base {
	case "smallint", "int", "mediumint", "tinyint", "bigint", "integer", "int2", "int4", "int8",
		"int16", "int32", "int64", "int128", "int256",
		"uint8", "uint16", "uint32", "uint64", "uint128", "uint256":
		return "int"
	case "date", "timestamp", "datetime", "timestamptz", "date32", "datetime64":
		return "date"
	case "char", "character", "varchar", "text", "mediumtext", "tinytext", "longtext",
		"string", "fixedstring", "enum8", "enum16", "ipv4", "ipv6":
		return "text"
	case "bytea", "blob", "binary", "varbinary", "tinyblob", "mediumblob", "longblob":
		return "binary"
	case "decimal", "numeric", "decimal32", "decimal64", "decimal128", "decimal256":
		return "decimal"
	case "float", "real", "double", "float32", "float64":
		return "float"
	case "boolean", "bool":
		return "boolean"
	}
	return t
}

// clickHouseCompositeTypes lists ClickHouse container/special types that no
// supported sync target can hold as a single scalar value.
var clickHouseCompositeTypes = map[string]bool{
	"array": true, "map": true, "tuple": true, "nested": true,
	"variant": true, "dynamic": true, "json": true, "object": true,
	"aggregatefunction": true, "simpleaggregatefunction": true,
	"point": true, "ring": true, "polygon": true, "multipolygon": true,
	"linestring": true, "multilinestring": true,
}

func isClickHouseCompositeType(typ string) bool {
	t := clickHouseTypeBase(typ)
	base, _, _ := strings.Cut(t, "(")
	base, _, _ = strings.Cut(base, " ")
	return clickHouseCompositeTypes[base]
}

// validateClickHouseSyncTable rejects ClickHouse source columns whose values
// cannot be copied into a MySQL/PostgreSQL/SQLite column.
func validateClickHouseSyncTable(t table, target string) error {
	// Existing tables must use the same scalar and precision limits as new
	// ones. The SQLite test fixture has no DDL mapping of its own.
	if target == "sqlite" {
		target = "postgres"
	}
	dialect := ddlDialect{from: "clickhouse", to: target}
	for _, f := range t.Fields {
		if f.Generated {
			return fmt.Errorf("字段 %s 为 MATERIALIZED/ALIAS 生成列，暂不支持同步或自动建表，请手工处理", f.Name)
		}
		if isClickHouseCompositeType(f.Type) {
			return fmt.Errorf("字段 %s 的类型 %s 无法同步：ClickHouse 的 Array/Map/Tuple/Nested 等复合类型暂不支持同步", f.Name, f.Type)
		}
		if _, err := dialect.typeSQL(ddlColumn{Type: f.Type}); err != nil {
			return fmt.Errorf("字段 %s：%w", f.Name, err)
		}
	}
	return nil
}

// clickHouseKind reports whether s is a ClickHouse connection, with or
// without an open handle.
func clickHouseKind(s *source) bool {
	return s != nil && s.Info.Kind == "clickhouse"
}

// dorisKind reports whether s is a SelectDB / Doris connection, with or
// without an open handle.
func dorisKind(s *source) bool {
	return s != nil && s.Info.Kind == "doris"
}

// elasticsearchKind reports whether s is an Elasticsearch connection, with or
// without an open handle.
func elasticsearchKind(s *source) bool {
	return s != nil && s.Info.Kind == "elasticsearch"
}

func mongodbKind(s *source) bool {
	return s != nil && s.Info.Kind == "mongodb"
}

func rabbitKind(s *source) bool {
	return s != nil && s.Info.Kind == "rabbitmq"
}

func rocketKind(s *source) bool {
	return s != nil && s.Info.Kind == "rocketmq"
}

// clickHouseSyncSource reports whether s can serve as a read-only sync source.
func clickHouseSyncSource(s *source) bool {
	return clickHouseKind(s) && s.db != nil
}

var (
	errClickHouseCompare     = errors.New("ClickHouse 暂不支持数据比对与结构修复：排序键非唯一约束且不提供事务快照")
	errClickHouseSyncTarget  = errors.New("ClickHouse 暂不支持作为同步目标")
	errClickHouseIncremental = errors.New("ClickHouse 排序键不保证唯一，仅支持全量同步")
	errDorisCompare          = errors.New("SelectDB / Doris 暂不支持数据比对与结构修复：不提供事务快照与结构迁移")
	errDorisSync             = errors.New("SelectDB / Doris 暂不支持数据同步")
	errElasticsearchCompare  = errors.New("Elasticsearch 暂不支持数据比对与结构修复：当前仅支持只读查询与命令控制台")
	errElasticsearchSync     = errors.New("Elasticsearch 暂不支持数据同步：当前仅支持只读查询与命令控制台")
	errMongoCompare          = errors.New("MongoDB 暂不支持数据比对与结构修复：当前仅支持只读查询与命令控制台")
	errMongoSync             = errors.New("MongoDB 暂不支持数据同步：当前仅支持只读查询与命令控制台")
	errRabbitCompare         = errors.New("RabbitMQ 暂不支持数据比对与结构修复：当前仅支持只读查询与命令控制台")
	errRabbitSync            = errors.New("RabbitMQ 暂不支持数据同步：当前仅支持只读查询与命令控制台")
	errRocketCompare         = errors.New("RocketMQ 暂不支持数据比对与结构修复：当前仅支持只读查询与命令控制台")
	errRocketSync            = errors.New("RocketMQ 暂不支持数据同步：当前仅支持只读查询与命令控制台")
)

func validReadPair(src, dst *source) error {
	// Shared by compare/preview/repair and automation compare checks.
	if clickHouseKind(src) || clickHouseKind(dst) {
		return errClickHouseCompare
	}
	if dorisKind(src) || dorisKind(dst) {
		return errDorisCompare
	}
	if elasticsearchKind(src) || elasticsearchKind(dst) {
		return errElasticsearchCompare
	}
	if mongodbKind(src) || mongodbKind(dst) {
		return errMongoCompare
	}
	if rabbitKind(src) || rabbitKind(dst) {
		return errRabbitCompare
	}
	if rocketKind(src) || rocketKind(dst) {
		return errRocketCompare
	}
	if !src.supportsDB("compare") || !dst.supportsDB("compare") {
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

// validSyncReadPair is validReadPair's sync counterpart: a ClickHouse source
// (read-only, no transactions) may copy into an existing SQL target.
func validSyncReadPair(src, dst *source) error {
	if dorisKind(src) || dorisKind(dst) {
		return errDorisSync
	}
	if elasticsearchKind(src) || elasticsearchKind(dst) {
		return errElasticsearchSync
	}
	if mongodbKind(src) || mongodbKind(dst) {
		return errMongoSync
	}
	if rabbitKind(src) || rabbitKind(dst) {
		return errRabbitSync
	}
	if rocketKind(src) || rocketKind(dst) {
		return errRocketSync
	}
	if !src.supportsDB("syncSource") || !dst.supportsDB("syncTarget") {
		return errors.New("请连接 SQL 或 ClickHouse 源库与 MySQL、PostgreSQL 或 SQLite 目标库")
	}
	if src == dst || src.Info.ID == dst.Info.ID || src.endpoint != "" && src.endpoint == dst.endpoint {
		return errors.New("源库和目标库不能是同一个数据库")
	}
	if src.Info.SyncOnly || src.Info.Demo != dst.Info.Demo || dst.Info.Demo && (!dst.Info.SyncOnly || dst.writer == nil) {
		return errors.New("示例库只能同步到专用的 sync_demo")
	}
	return nil
}

// validSyncPair accepts ClickHouse only as the source of a sync job and
// never as its target.
func validSyncPair(src, dst *source) error {
	if clickHouseKind(dst) {
		return errClickHouseSyncTarget
	}
	if err := validSyncReadPair(src, dst); err != nil {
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
	switch clickHouseTypeBase(from) {
	case "boolean", "bool":
		return strings.HasPrefix(to, "tinyint(1)")
	case "uuid":
		return to == "char(36)"
	case "jsonb":
		return to == "json"
	}
	return false
}

func planSync(ctx context.Context, src, dst *source, spec syncSpec) ([]copyPlan, string, error) {
	if err := validSyncPair(src, dst); err != nil {
		return nil, "", err
	}
	if spec.Mode != "full" && spec.Mode != "incremental" {
		return nil, "", errors.New("请选择全量或增量同步")
	}
	// ClickHouse sorting/primary keys are not unique constraints.
	if clickHouseKind(src) && spec.Mode != "full" {
		return nil, "", errClickHouseIncremental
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
		if clickHouseKind(src) {
			if err = validateClickHouseSyncTable(t, dst.Info.Kind); err != nil {
				return nil, "", fmt.Errorf("%s：%w", tableTitle(t.Namespace, t.Name), err)
			}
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
		p := copyPlan{From: t, To: target, Cursor: item.Cursor, sourceKind: src.Info.Kind}
		if err = validatePlan(ctx, dst, &p, spec.Mode); err != nil {
			return nil, "", fmt.Errorf("%s：%w", tableTitle(t.Namespace, t.Name), err)
		}
		p.target, err = readSyncTarget(ctx, dst.db, dst.Info.Kind, target)
		if err != nil {
			return nil, "", fmt.Errorf("%s：%w", tableTitle(ns, t.Name), err)
		}
		if clickHouseKind(src) && dst.Info.Kind != "sqlite" {
			if err := checkClickHousePrecision(dst, &p); err != nil {
				return nil, "", fmt.Errorf("%s：%w", tableTitle(ns, t.Name), err)
			}
		}
		if relationalSync(src.Info.Kind) && relationalSync(dst.Info.Kind) {
			if err := checkSyncPrecision(ctx, src, dst, p); err != nil {
				return nil, "", fmt.Errorf("%s：%w", tableTitle(t.Namespace, t.Name), err)
			}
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
		pgUint := p.sourceKind == "clickhouse" && dst.Info.Kind == "postgres" && d.Type == "numeric" && clickHouseTypeBase(f.Type) == "uint64"
		clock := relationalSync(p.sourceKind) && relationalSync(dst.Info.Kind) && isSyncTime(f.Type) && isSyncTime(d.Type)
		if !ok || !pgUint && !clock && !compatibleColumn(f.Type, d.Type) {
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
	return checkEffects(ctx, dst.db, dst.Info.Kind, p.To, mode)
}

// Refuse operations with implicit writes to other tables.
func checkEffects(ctx context.Context, db syncReader, kind string, t table, mode string) error {
	var unsafe, invalidTable bool
	var err error
	switch kind {
	case "mysql":
		// A DROP/RENAME or ALTER between planning and acquiring the metadata
		// lock can leave a same-named, non-transactional destination.
		err = db.QueryRowContext(ctx, `SELECT NOT EXISTS(
			SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() AND BINARY table_name=BINARY ?
			AND table_type='BASE TABLE' AND engine='InnoDB'),
			EXISTS(SELECT 1 FROM information_schema.triggers WHERE event_object_schema=DATABASE() AND event_object_table=?)
			OR EXISTS(SELECT 1 FROM information_schema.referential_constraints
			WHERE unique_constraint_schema=DATABASE() AND referenced_table_name=? AND
			((? AND delete_rule IN ('CASCADE','SET NULL','SET DEFAULT')) OR
			 (? AND update_rule IN ('CASCADE','SET NULL','SET DEFAULT'))))`, t.Name, t.Name, t.Name, mode == "full", mode == "incremental").Scan(&invalidTable, &unsafe)
	case "postgres":
		// Roots of declarative partitions are valid sync destinations. Plain
		// table inheritance would silently include unselected child rows.
		err = db.QueryRowContext(ctx, `WITH RECURSIVE targets(id) AS (
			SELECT $1::regclass::oid UNION SELECT i.inhrelid FROM pg_catalog.pg_inherits i JOIN targets t ON t.id=i.inhparent
		)
		SELECT EXISTS(
			SELECT 1 FROM targets t JOIN pg_catalog.pg_class c ON c.oid=t.id
			WHERE c.relkind NOT IN ('r','p') OR c.relrowsecurity OR c.relhasrules
			OR (c.oid=$1::regclass AND $4<>'' AND c.relkind::text<>$4)
			OR (NOT c.relispartition AND EXISTS(SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid=c.oid))
		), EXISTS(SELECT 1 FROM pg_catalog.pg_trigger WHERE tgrelid IN (SELECT id FROM targets) AND NOT tgisinternal AND tgenabled<>'D')
			OR EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE confrelid IN (SELECT id FROM targets) AND
			(($2 AND confdeltype IN ('c','n','d')) OR ($3 AND confupdtype IN ('c','n','d'))))`, qualified("postgres", t), mode == "full", mode == "incremental", t.Engine).Scan(&invalidTable, &unsafe)
	}
	if err != nil {
		return syncFailure("无法检查目标表类型、触发器或外键", err)
	}
	if invalidTable {
		if kind == "mysql" {
			return errors.New("目标表缺失或已不是 InnoDB 普通表，已停止写入")
		}
		return errors.New("目标表类型已变化或涉及传统继承、规则、行级安全策略等不支持的结构，已停止写入")
	}
	if unsafe {
		return errors.New("目标表有触发器或外键级联写入风险，已停止以避免影响其他表")
	}
	return nil
}
