package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// SQL for display and bound statements for execution are generated together.
// Untrusted data is never interpolated into an executed DML statement.
type rowRepair struct {
	before, after     cells
	statement, lookup string
	args, key         []any
}

type repairPlan struct {
	Statements []string  `json:"statements"`
	Warnings   []string  `json:"warnings"`
	Affected   int       `json:"affected"`
	Token      string    `json:"token"`
	Expires    time.Time `json:"expires"`
	target     ddlShape
	rows       []rowRepair
	size       int
}

func repairLiteral(d ddlDialect, f field, v *string) (string, any, error) {
	if v == nil {
		return "NULL", nil, nil
	}
	s := *v
	switch typeFamily(f.Type) {
	case "binary":
		buf, err := hex.DecodeString(s)
		if err != nil {
			return "", nil, errors.New("二进制字段格式不受支持")
		}
		if d.to == "postgres" {
			return "decode('" + s + "','hex')", buf, nil
		}
		return "X'" + s + "'", buf, nil
	case "int", "float", "decimal":
		if !numberLiteral.MatchString(s) {
			return "", nil, errors.New("特殊数值请手工处理")
		}
		return s, s, nil
	case "boolean":
		if s != "true" && s != "false" {
			return "", nil, errors.New("无效的布尔值")
		}
		return strings.ToUpper(s), s == "true", nil
	}
	if strings.HasPrefix(strings.ToLower(f.Type), "bit") {
		return "", nil, errors.New("位字段请手工处理")
	}
	return d.quote(s), s, nil
}

func (plan *repairPlan) add(p *comparison, d ddlDialect, src, dst cells) error {
	r := rowRepair{before: dst, after: src}
	kind := d.to
	var cols, values, params, assign, bound, conditions, keys []string
	for i, f := range p.from.Fields {
		col := identifier(kind, f.Name)
		literal, arg, err := repairLiteral(d, f, src[i])
		if err != nil {
			return fmt.Errorf("字段 %s：%w", f.Name, err)
		}
		if f.Primary {
			r.key = append(r.key, arg)
			keys = append(keys, col+" = "+marker(kind, len(r.key)))
			conditions = append(conditions, col+" = "+literal)
		}
		if dst == nil {
			cols = append(cols, col)
			values = append(values, literal)
			r.args = append(r.args, arg)
			params = append(params, marker(kind, len(r.args)))
		} else if !f.Primary && (!sameCell(src[i], dst[i]) || kind == "mysql") {
			// Assign all MySQL payload fields to suppress implicit ON UPDATE values.
			assign = append(assign, col+" = "+literal)
			r.args = append(r.args, arg)
			bound = append(bound, col+" = "+marker(kind, len(r.args)))
		}
	}
	name := qualified(kind, p.to)
	var display string
	if dst == nil {
		start := "INSERT INTO " + name + " (" + strings.Join(cols, ", ") + ") VALUES ("
		display = start + strings.Join(values, ", ") + ")"
		r.statement = start + strings.Join(params, ", ") + ")"
	} else {
		start := "UPDATE " + name + " SET "
		display = start + strings.Join(assign, ", ") + " WHERE " + strings.Join(conditions, " AND ")
		var where []string
		for j, i := range p.keys {
			r.args = append(r.args, r.key[j])
			where = append(where, identifier(kind, p.from.Fields[i].Name)+" = "+marker(kind, len(r.args)))
		}
		r.statement = start + strings.Join(bound, ", ") + " WHERE " + strings.Join(where, " AND ")
	}
	r.lookup = p.projection(kind, p.to) + " WHERE " + strings.Join(keys, " AND ")
	if kind != "sqlite" {
		r.lookup += " FOR UPDATE"
	}
	plan.size += len(display)
	for _, v := range dst {
		if v != nil {
			plan.size += len(*v)
		}
	}
	if plan.size > maxRepairSQL {
		return errors.New("修复批次超过 2 MiB，请缩小单行数据或使用同步任务")
	}
	plan.Statements = append(plan.Statements, display)
	plan.rows = append(plan.rows, r)
	plan.Affected++
	return nil
}

func (p *comparison) checkRepair(ctx context.Context) error {
	if err := validPair(p.src, p.dst); err != nil {
		return err
	}
	if p.dst.Info.Kind == "mysql" && p.to.Engine != "InnoDB" {
		return errors.New("仅允许修复 InnoDB 目标表")
	}
	for _, f := range p.to.Fields {
		if f.Generated {
			return fmt.Errorf("目标列 %s 是生成列或强制自增列，请手工处理", f.Name)
		}
	}
	if err := checkEffects(ctx, p.dst.db, p.dst.Info.Kind, p.to, "incremental"); err != nil {
		return err
	}
	if p.dst.Info.Kind == "postgres" {
		var unsafe bool
		err := p.dst.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_inherits WHERE inhparent=$1::regclass)
			OR EXISTS(SELECT 1 FROM pg_rewrite WHERE ev_class=$1::regclass AND ev_type IN ('2','3'))`, qualified("postgres", p.to)).Scan(&unsafe)
		if err != nil || unsafe {
			return errors.New("目标表存在继承或规则风险，或无法确认依赖，已禁用修复")
		}
	}
	return nil
}

func (p *comparison) buildRepair(ctx context.Context, kind string, conn *sql.Conn) (repairPlan, [32]byte, error) {
	var digest [32]byte
	plan := repairPlan{Warnings: []string{}}
	if err := validPair(p.src, p.dst); err != nil {
		return plan, digest, err
	}
	d := ddlDialect{from: p.src.Info.Kind, to: p.dst.Info.Kind}
	mode, err := d.sessionMode(ctx, p.dst, conn)
	if err != nil {
		return plan, digest, err
	}
	if d.to == "mysql" && (!strings.Contains(mode, "STRICT_") || p.to.Engine != "InnoDB") {
		return plan, digest, errors.New("MySQL 修复要求 InnoDB 和严格 SQL 模式")
	}
	schema, err := compareSchema(ctx, p.src, p.dst, p.from, p.to, d)
	if err != nil {
		return plan, digest, err
	}
	switch kind {
	case "schema":
		if len(schema.Statements) == 0 {
			return plan, digest, errors.New("没有可以自动执行的结构变更，请重新比对")
		}
		plan.target = schema.target
		plan.Statements = schema.Statements
		plan.Warnings = append(plan.Warnings, schema.Warnings...)
		for _, c := range schema.Changes {
			if c.Action != "review" {
				plan.Affected++
			}
		}
		plan.Warnings = append(plan.Warnings, "结构变更可能锁表，执行前请核对依赖、备份和变更窗口。")
		if d.to == "mysql" {
			plan.Warnings = append(plan.Warnings, "MySQL ALTER TABLE 隐式提交，执行后无法通过事务回滚。")
		}
	case "data":
		if err := p.checkRepair(ctx); err != nil {
			return plan, digest, err
		}
		r, err := p.scan(ctx, func(a, b cells) error { return plan.add(p, d, a, b) })
		if err != nil {
			return plan, digest, err
		}
		if r.DataError != "" {
			return plan, digest, errors.New(r.DataError)
		}
		if len(plan.rows) == 0 {
			return plan, digest, errors.New("没有需要补齐或更新的数据，请重新比对")
		}
		plan.Warnings = append(plan.Warnings, fmt.Sprintf("本次处理 %d 行，保留仅目标库有的 %d 行。SQL 含业务数据，请谨慎复制。", plan.Affected, r.Extra))
		if r.Missing+r.Changed > maxRepairRows {
			plan.Warnings = append(plan.Warnings, "单次最多 200 行，完成后请重新比对剩余差异。")
		}
		if d.to == "postgres" {
			plan.Warnings = append(plan.Warnings, "如写入显式自增 ID，独立写入前请核对目标序列。")
		}
	default:
		return plan, digest, errors.New("修复类型无效")
	}
	// Bind the full prior values as well as the displayed SQL. In particular,
	// an UPDATE may be textually identical after a concurrent target edit.
	sum := sha256.New()
	enc := json.NewEncoder(sum)
	_ = enc.Encode(schema.Digest)
	_ = enc.Encode(plan)
	for _, r := range plan.rows {
		_ = enc.Encode(r.before)
	}
	return plan, [32]byte(sum.Sum(nil)), nil
}

func (s *syncService) previewRepair(ctx context.Context, req repairRequest) (repairPlan, error) {
	a, b := s.h.get(req.Source), s.h.get(req.Target)
	if err := validPair(a, b); err != nil {
		return repairPlan{}, err
	}
	p, err := openComparison(ctx, a, b, req.Table)
	if err != nil {
		return repairPlan{}, err
	}
	plan, digest, err := p.buildRepair(ctx, req.Kind, nil)
	if err != nil {
		return repairPlan{}, err
	}
	target := ddlRequest{Source: req.Source, Target: req.Target, Tables: []selection{req.Table}}
	plan.Token, plan.Expires, err = s.issueChange(target, a, b, req.Kind, digest)
	return plan, err
}

func (s *syncService) applyRepair(ctx context.Context, c syncConfirmation) (int, error) {
	t, a, b, err := s.claimChange(c, false)
	if err != nil {
		return 0, err
	}
	defer s.releaseChange()
	p, err := openComparison(ctx, a, b, t.request.Tables[0])
	if err != nil {
		return 0, err
	}
	writer := b.db
	if b.Info.SyncOnly {
		writer = b.writer
	}
	conn, err := writer.Conn(ctx)
	if err != nil {
		return 0, errors.New("无法打开目标连接")
	}
	defer conn.Close()
	plan, digest, err := p.buildRepair(ctx, t.kind, conn)
	if err != nil {
		return 0, err
	}
	if t.digest != digest || !time.Now().Before(t.expires) {
		return 0, errors.New("数据、结构或预览已变化，请重新比对并预览")
	}
	tables := []selection{{Name: p.to.Name, Namespace: p.to.Namespace}}
	return s.trackedWrite(ctx, a, b, t.kind, tables, func() (int, error) {
		if t.kind == "schema" && b.Info.Kind == "mysql" {
			if len(plan.Statements) != 1 {
				return 0, errors.New("MySQL 结构变更必须合为单条 ALTER")
			}
			if _, err := conn.ExecContext(ctx, plan.Statements[0]); err != nil {
				return 0, fmt.Errorf("结构变更未获成功确认%s，%w", ddlErrorCode(err), errWriteUnknown)
			}
			return plan.Affected, nil
		}
		err := writeTransaction(ctx, conn, func(tx *sql.Tx) error {
			if t.kind == "schema" {
				if b.Info.Kind == "postgres" {
					if err := lockRepairShape(ctx, tx, p.to, plan.target, t.expires); err != nil {
						return err
					}
				}
				for i, stmt := range plan.Statements {
					if _, err := tx.ExecContext(ctx, stmt); err != nil {
						return fmt.Errorf("第 %d 条结构变更失败%s，已回滚，请核对依赖、权限和锁", i+1, ddlErrorCode(err))
					}
				}
				return nil
			}
			if err := lockSyncTable(ctx, tx, b.Info.Kind, p.to); err != nil {
				return errors.New("无法锁定修复目标表")
			}
			if err := checkEffects(ctx, tx, b.Info.Kind, p.to, "incremental"); err != nil {
				return err
			}
			return p.writeRepairs(ctx, tx, plan.rows)
		})
		if err != nil {
			return 0, err
		}
		return plan.Affected, nil
	})
}

// ALTER may queue behind another migration. Compare with the very same
// target metadata used in the approved digest after acquiring its DDL lock.
func lockRepairShape(ctx context.Context, tx *sql.Tx, t table, expected ddlShape, expires time.Time) error {
	const kind = "postgres"
	if _, err := tx.ExecContext(ctx, "LOCK TABLE ONLY "+qualified(kind, t)+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		return errors.New("无法独占锁定结构修复目标表，已停止变更")
	}
	var standalone bool
	if err := tx.QueryRowContext(ctx, `SELECT relkind='r' AND NOT EXISTS(
		SELECT 1 FROM pg_catalog.pg_inherits WHERE inhparent=c.oid OR inhrelid=c.oid)
		FROM pg_catalog.pg_class c WHERE c.oid=$1::regclass`, qualified(kind, t)).Scan(&standalone); err != nil || !standalone {
		return errors.New("无法确认修复目标仍为独立普通表，请重新比对")
	}
	current, err := readShapeFrom(ctx, tx, kind, t)
	if err != nil || !sameShape(current, expected) || !time.Now().Before(expires) {
		return errors.New("锁表后目标结构已变化或预览已失效，请重新比对并预览")
	}
	return nil
}

func (p *comparison) writeRepairs(ctx context.Context, tx *sql.Tx, rows []rowRepair) error {
	for i, r := range rows {
		if r.before != nil {
			locked, err := p.readRow(tx.QueryRowContext(ctx, r.lookup, r.key...))
			if err != nil || !slices.EqualFunc(locked, r.before, sameCell) {
				return errors.New("目标记录已变化或无法锁定，整批回滚，请重新比对")
			}
		}
		// INSERT has no upsert clause. Concurrent inserts and secondary
		// unique conflicts must abort the batch, never update a different row.
		res, err := tx.ExecContext(ctx, r.statement, r.args...)
		if err != nil {
			return fmt.Errorf("第 %d 行修复失败%s，整批回滚，请核对约束、权限和数据", i+1, ddlErrorCode(err))
		}
		n, err := res.RowsAffected()
		actual, readErr := p.readRow(tx.QueryRowContext(ctx, r.lookup, r.key...))
		if err != nil || n != 1 || readErr != nil || !slices.EqualFunc(actual, r.after, sameCell) {
			return fmt.Errorf("第 %d 行写后校验不一致，整批回滚，请核对精度、时区和字段类型", i+1)
		}
	}
	return nil
}
