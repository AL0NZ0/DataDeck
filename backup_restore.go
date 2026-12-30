package main

import (
	"archive/zip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

var errRestoreUnknown = errors.New("恢复结果待核实，请先核对目标数据")

type restoreRequest struct {
	Target string      `json:"target"`
	Tables []selection `json:"tables"`
}
type restoreTicket struct {
	id      string
	req     restoreRequest
	digest  [32]byte
	expires time.Time
}
type restoreTable struct {
	backupTable
	Existing   bool     `json:"existing"`
	TargetRows int64    `json:"targetRows"`
	Statements []string `json:"statements"`
	member     int
	ddl        []string
	oldSum     [32]byte
	target     table
	shape      ddlShape
}
type restorePreview struct {
	Token    string         `json:"token"`
	Expires  time.Time      `json:"expires"`
	Tables   []restoreTable `json:"tables"`
	Warnings []string       `json:"warnings"`
}

func validRestore(e backupEntry, dst *source) error {
	if e.Kind == "clickhouse" || clickHouseKind(dst) {
		return errClickHouseBackup
	}
	if e.Kind == "doris" || dorisKind(dst) {
		return errDorisBackup
	}
	if e.Kind == "elasticsearch" || elasticsearchKind(dst) {
		return errElasticsearchBackup
	}
	if e.Kind == "mongodb" || e.Kind == "rabbitmq" || e.Kind == "rocketmq" || mongodbKind(dst) || rabbitKind(dst) || rocketKind(dst) {
		return errors.New("MongoDB / RabbitMQ / RocketMQ 暂不支持备份归档与恢复：当前仅支持只读查询与命令控制台")
	}
	if !dst.supportsDB("backup") || e.Kind != dst.Info.Kind || e.Demo != dst.Info.Demo {
		return errors.New("请连接与备份相同引擎的目标库，演示库与外部库相互隔离")
	}
	if dst.Info.Environment == "prod" || (dst.Info.Demo && (!dst.Info.SyncOnly || dst.writer == nil)) || (!dst.Info.Demo && !dst.Info.Writable) {
		return errors.New("请使用获授权的可写目标，示例只允许恢复到 sync_demo")
	}
	if !e.Local {
		return errors.New("请先将远程备份下载到本机")
	}
	return nil
}
func (b *backupService) preview(ctx context.Context, id string, req restoreRequest) (restorePreview, error) {
	var empty restorePreview
	b.mu.Lock()
	i, e := b.entry(id)
	b.mu.Unlock()
	if i < 0 {
		return empty, errArchive
	}
	dst := b.h.get(req.Target)
	if err := validRestore(e, dst); err != nil {
		return empty, err
	}
	file, _, m, err := openArchive(ctx, b.path(id), e)
	if err != nil {
		return empty, err
	}
	defer file.Close()
	plan, digest, err := planRestore(ctx, dst, e, m, req, nil)
	if err != nil {
		return empty, err
	}
	if jobs := b.h.jobs; jobs != nil {
		jobs.mu.Lock()
		defer jobs.mu.Unlock()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	for k, v := range b.tickets {
		if !v.expires.After(now) {
			delete(b.tickets, k)
		}
	}
	if len(b.tickets) >= 64 {
		return empty, errors.New("待确认的恢复预览过多")
	}
	plan.Token, plan.Expires = rand.Text(), now.Add(5*time.Minute)
	b.tickets[plan.Token] = restoreTicket{id, req, digest, plan.Expires}
	return plan, nil
}
func planRestore(ctx context.Context, dst *source, e backupEntry, m archiveManifest, req restoreRequest, conn *sql.Conn) (restorePreview, [32]byte, error) {
	var zero [32]byte
	out := restorePreview{Warnings: []string{"已有表保留原结构，将先生成本地保护备份，再在同一事务中清空并写回所选表。", "仅恢复普通表和行数据，不重建视图、外键、触发器或权限。"}}
	d := ddlDialect{from: e.Kind, to: e.Kind}
	mode, err := d.sessionMode(ctx, dst, conn)
	if err != nil {
		return out, zero, err
	}
	if d.to == "mysql" && !strings.Contains(mode, "STRICT_") {
		return out, zero, errors.New("目标 MySQL 需启用严格模式")
	}
	current, err := dst.schema(ctx)
	if err != nil {
		return out, zero, errors.New("无法读取目标库结构")
	}
	catalog := map[string]table{}
	for _, t := range current {
		catalog[tableKey(t.Namespace, t.Name)] = t
	}
	selected := map[string]bool{}
	for _, s := range req.Tables {
		k := tableKey(s.Namespace, s.Name)
		if selected[k] || s.Cursor != "" {
			return out, zero, errors.New("无效或重复的恢复范围")
		}
		selected[k] = true
	}
	sum := sha256.New()
	enc := json.NewEncoder(sum)
	_ = enc.Encode(e.SHA256)
	_ = enc.Encode(req)
	names := map[string]bool{}
	for i, part := range m.Tables {
		t := part.Table
		k := tableKey(t.Namespace, t.Name)
		if len(req.Tables) > 0 && !selected[k] {
			continue
		}
		delete(selected, k)
		title := tableTitle(t.Namespace, t.Name)
		cur, exists := catalog[k]
		item := restoreTable{backupTable: backupTable{t.Name, t.Namespace, part.Rows}, Existing: exists, member: i}
		if exists {
			if cur.View {
				return out, zero, fmt.Errorf("%s 目标名称被视图占用", title)
			}
			if err := validatePlan(ctx, dst, &copyPlan{From: t, To: cur}, "full"); err != nil {
				return out, zero, fmt.Errorf("%s：%w", title, err)
			}
			for _, f := range t.Fields {
				if typeFamily(f.Type) != "date" {
					continue
				}
				for _, to := range cur.Fields {
					if to.Name != f.Name {
						continue
					}
					instant := func(typ string) bool { return d.to == "mysql" && strings.HasPrefix(strings.ToLower(typ), "timestamp") }
					if temporalKind(f.Type) != temporalKind(to.Type) || instant(f.Type) != instant(to.Type) {
						return out, zero, fmt.Errorf("%s.%s 日期或时区语义不一致，已停止恢复", title, f.Name)
					}
				}
			}
			shape, err := readShape(ctx, dst, cur)
			if err != nil {
				return out, zero, err
			}
			item.target, item.shape = cur, shape
			_ = enc.Encode(shape)
			item.Statements = append(item.Statements, "DELETE FROM "+archiveRelation(d.to, t))
		} else {
			if d.to == "postgres" {
				notes, err := reservePGNames(ctx, dst.db, t, part.Shape, names)
				if err != nil {
					return out, zero, err
				}
				out.Warnings = append(out.Warnings, notes...)
			}
			ddl, err := d.render(t, part.Shape)
			if err != nil {
				return out, zero, err
			}
			item.ddl = ddl.Statements
			item.Statements = append(item.Statements, ddl.Statements...)
			out.Warnings = append(out.Warnings, ddl.Warnings...)
		}
		if part.Rows > 0 {
			var cols, params []string
			for j, f := range t.Fields {
				cols = append(cols, identifier(d.to, f.Name))
				params = append(params, marker(d.to, j+1))
			}
			item.Statements = append(item.Statements, "INSERT INTO "+qualified(d.to, t)+" ("+strings.Join(cols, ", ")+") VALUES ("+strings.Join(params, ", ")+")")
		}
		out.Tables = append(out.Tables, item)
	}
	if len(selected) > 0 || len(out.Tables) == 0 {
		return out, zero, errors.New("备份中不存在所选表")
	}
	tx, release, err := archiveSnapshot(ctx, dst)
	if err != nil {
		return out, zero, err
	}
	defer release()
	defer tx.Rollback()
	for i := range out.Tables {
		item := &out.Tables[i]
		if !item.Existing {
			continue
		}
		t := m.Tables[item.member].Table
		item.TargetRows, item.oldSum, err = archiveRows(ctx, tx, e.Kind, t, nil, false, nil)
		if err != nil {
			return out, zero, err
		}
		_ = enc.Encode(item.oldSum)
	}
	if d.to == "mysql" {
		out.Warnings = append(out.Warnings, "MySQL 建表逐表提交，后续失败时新建空表可能保留。")
	}
	if d.to == "postgres" {
		out.Warnings = append(out.Warnings, "写入显式 ID 后，独立写入前请核对目标序列。")
	}
	_ = enc.Encode(out)
	return out, [32]byte(sum.Sum(nil)), nil
}

func (b *backupService) startRestore(c syncConfirmation) error {
	_, err := b.startRestoreAs(c, "internal")
	return err
}

func (b *backupService) claimRestore(c syncConfirmation) (restoreTicket, backupEntry, *source, error) {
	jobs := b.h.jobs
	jobs.mu.Lock()
	defer jobs.mu.Unlock()
	b.mu.Lock()
	t, ok := b.tickets[c.Token]
	delete(b.tickets, c.Token)
	_, e := b.entry(t.id)
	b.mu.Unlock()
	dst := b.h.get(t.req.Target)
	if !ok || !t.expires.After(time.Now()) || dst == nil || dst.Info.Name != c.Confirm {
		return t, e, nil, errors.New("目标名不匹配、确认失效或已使用，请重新预览")
	}
	if err := validRestore(e, dst); err != nil {
		return t, e, nil, err
	}
	tables := restoreSelections(e, t.req)
	if err := jobs.reserveWriteLocked(dst, tables...); err != nil {
		return t, e, nil, err
	}

	return t, e, dst, nil
}

func (b *backupService) startRestoreAs(c syncConfirmation, actor string) (string, error) {
	t, e, dst, err := b.claimRestore(c)
	if err != nil {
		return "", err
	}
	tables := restoreSelections(e, t.req)
	id := rand.Text()
	b.mu.Lock()
	i, e := b.entry(t.id)
	if i < 0 || !e.Local {
		err = errArchive
	} else {
		err = b.launchLocked(backupOperation{Kind: "restore", SourceName: dst.Info.Name, sourceID: dst.Info.ID}, func(ctx context.Context) (string, error) {
			defer b.h.jobs.releaseChange()
			r := writeRecord{
				writeView: writeView{ID: id, Version: rand.Text(), ArchiveID: e.ID, SourceName: e.SourceName,
					TargetName: dst.Info.Name, Actor: actor, Tables: tables, Started: time.Now(), Status: "running"},
				Endpoint: scheduleEndpoint(dst),
			}
			msg, err := b.restoreArchive(ctx, dst, e, t, func(tables []selection, safetyID string) error {
				r.Tables, r.SafetyID = tables, safetyID
				return b.beginRestore(r)
			})
			return b.finishRestore(r, msg, err)
		})
	}
	b.mu.Unlock()
	if err != nil {
		b.h.jobs.releaseChange()
		return "", err
	}
	return id, nil
}

// The owner must persist the pre-image ID before the first DDL or DML.
func (b *backupService) restoreArchive(ctx context.Context, dst *source, e backupEntry, ticket restoreTicket, beforeWrite func([]selection, string) error) (string, error) {
	f, z, m, err := openArchive(ctx, b.path(e.ID), e)
	if err != nil {
		return "", err
	}
	defer f.Close()
	writer := dst.db
	if dst.Info.SyncOnly {
		writer = dst.writer
	}
	conn, release, err := archiveConnection(ctx, writer, e.Kind)
	if err != nil {
		return "", err
	}
	defer release()
	plan, digest, err := planRestore(ctx, dst, e, m, ticket.req, conn)
	if err != nil {
		return "", err
	}
	if ticket.digest != digest || !ticket.expires.After(time.Now()) {
		return "", errors.New("目标内容、结构或预览已变化，未执行恢复，请重新预览")
	}
	var selected, existing []selection
	for _, item := range plan.Tables {
		table := selection{Namespace: item.Namespace, Name: item.Name}
		selected = append(selected, table)
		if item.Existing {
			existing = append(existing, table)
		} else if e.Kind == "mysql" && len(item.ddl) != 1 {
			return "", errArchive
		}
	}
	if err := b.h.jobs.guardWrite(dst, selected); err != nil {
		return "", err
	}
	var safety backupEntry
	if len(existing) > 0 {
		safety, err = b.capture(ctx, dst, backupRequest{Source: dst.Info.ID, Scope: "selected", Tables: existing}, "safety", "")
		if err != nil {
			return "", fmt.Errorf("保护备份失败，未执行恢复：%w", err)
		}
	}
	if err := beforeWrite(selected, safety.ID); err != nil {
		return "", err
	}
	// MySQL DDL is never executed inside the data transaction. Even the
	// first failed call can leave a table behind if the reply was lost.
	newTables := false
	if e.Kind == "mysql" {
		for _, item := range plan.Tables {
			if item.Existing {
				continue
			}
			if _, err = conn.ExecContext(ctx, item.ddl[0]); err != nil {
				return "", fmt.Errorf("%w，MySQL 建表未获确认%s，可能已保留新表", errRestoreUnknown, ddlErrorCode(err))
			}
			newTables = true
		}
	}
	var opts *sql.TxOptions
	if e.Kind == "mysql" {
		opts = &sql.TxOptions{Isolation: sql.LevelRepeatableRead}
	}
	tx, err := conn.BeginTx(ctx, opts)
	if err != nil {
		if newTables {
			return "", fmt.Errorf("%w，无法启动恢复事务，请核对 MySQL 已建表", errRestoreUnknown)
		}
		return "", errors.New("无法启动恢复事务")
	}
	defer tx.Rollback()
	n, err := b.restoreTables(ctx, tx, z, m, plan)
	if err != nil {
		if tx.Rollback() != nil {
			return "", fmt.Errorf("%w，恢复事务回滚未获确认", errRestoreUnknown)
		}
		if newTables {
			return "", fmt.Errorf("%w，数据已回滚，MySQL 新建空表可能保留", errRestoreUnknown)
		}
		return "", fmt.Errorf("%w，恢复事务已回滚", err)
	}
	if err = tx.Commit(); err != nil {
		return "", errRestoreUnknown
	}
	return fmt.Sprintf("恢复完成，已回读校验 %d 张表、%d 行", len(plan.Tables), n), nil
}

// Pin metadata for the entire batch before any catalog snapshot or data read.
// The data scan below additionally takes InnoDB row and gap locks.
func lockArchiveTarget(ctx context.Context, tx *sql.Tx, kind string, t table) error {
	if kind == "postgres" {
		_, err := tx.ExecContext(ctx, "LOCK TABLE "+archiveRelation(kind, t)+" IN SHARE ROW EXCLUSIVE MODE")
		return err
	}
	return lockSyncTable(ctx, tx, kind, t)
}

// Compare with the previewed destination. It may legitimately differ from
// the archive in indexes, column order and defaults.
func verifyArchiveTarget(ctx context.Context, tx *sql.Tx, kind string, t table, expected ddlShape) error {
	if err := checkEffects(ctx, tx, kind, t, "full"); err != nil {
		return err
	}
	if kind == "sqlite" {
		var triggers bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND tbl_name=? COLLATE NOCASE)", t.Name).Scan(&triggers); err != nil || triggers {
			return errors.New("无法排除目标表触发器，已停止写入")
		}
	}
	current, err := readShapeFrom(ctx, tx, kind, t)
	if err != nil || !sameShape(current, expected) {
		return changedTarget
	}
	return nil
}

func (b *backupService) restoreTables(ctx context.Context, tx *sql.Tx, z *zip.Reader, m archiveManifest, plan restorePreview) (int64, error) {
	for _, item := range plan.Tables {
		if item.Existing || m.Kind == "mysql" {
			if err := lockArchiveTarget(ctx, tx, m.Kind, m.Tables[item.member].Table); err != nil {
				return 0, errors.New("无法锁定待恢复表")
			}
		}
	}
	for _, item := range plan.Tables {
		t := m.Tables[item.member].Table
		if !item.Existing {
			if m.Kind == "mysql" {
				// CREATE TABLE already committed outside this transaction.
				if err := checkEffects(ctx, tx, m.Kind, t, "full"); err != nil {
					return 0, err
				}
				n, _, err := archiveRows(ctx, tx, m.Kind, t, nil, true, nil)
				if err != nil || n != 0 {
					return 0, changedTarget
				}
			} else {
				for _, stmt := range item.ddl {
					if _, err := tx.ExecContext(ctx, stmt); err != nil {
						return 0, fmt.Errorf("%s 建表失败%s", item.Name, ddlErrorCode(err))
					}
				}
			}
			continue
		}
		if err := verifyArchiveTarget(ctx, tx, m.Kind, item.target, item.shape); err != nil {
			return 0, fmt.Errorf("%s %w，请重新预览", item.Name, err)
		}
		n, digest, err := archiveRows(ctx, tx, m.Kind, t, nil, true, nil)
		if err != nil || n != item.TargetRows || digest != item.oldSum {
			return 0, fmt.Errorf("%s 目标数据已变化，请重新预览", item.Name)
		}
	}
	for _, item := range slices.Backward(plan.Tables) {
		if !item.Existing {
			continue
		}
		t := m.Tables[item.member].Table
		result, err := tx.ExecContext(ctx, "DELETE FROM "+archiveRelation(m.Kind, t))
		if err != nil {
			return 0, fmt.Errorf("%s 清理失败%s，请检查依赖和权限", item.Name, ddlErrorCode(err))
		}
		if n, err := result.RowsAffected(); err != nil || n != item.TargetRows {
			return 0, fmt.Errorf("%s 实际清理行数与预览不一致", item.Name)
		}
	}
	var total int64
	for _, item := range plan.Tables {
		part := m.Tables[item.member]
		progress := func(n int64) { b.progress(tableTitle(item.Namespace, item.Name), total+n) }
		progress(0)
		if err := restoreMember(ctx, tx, z, m.Kind, item.member, part, progress); err != nil {
			return 0, fmt.Errorf("%s：%w", item.Name, err)
		}
		total += part.Rows
	}
	for _, item := range plan.Tables {
		part := m.Tables[item.member]
		n, digest, err := archiveRows(ctx, tx, m.Kind, part.Table, nil, false, nil)
		if err != nil || part.Rows != n || part.Sum != digest {
			return 0, fmt.Errorf("%s 恢复后内容校验失败", item.Name)
		}
	}
	return total, nil
}

func restoreMember(ctx context.Context, tx *sql.Tx, z *zip.Reader, kind string, i int, part archiveTable, progress func(int64)) error {
	file, err := z.Open(dataMember(i))
	if err != nil {
		return errArchive
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	t := part.Table
	width := len(t.Fields)
	if width == 0 || width > 512 {
		return errArchive
	}
	limit := min(200, 30000/width) * width
	p := copyPlan{From: t, To: t}
	var args []any
	var count int64
	size := 0
	for {
		var row cells
		err := decoder.Decode(&row)
		if err != nil && err != io.EOF {
			return errArchive
		}
		if err == nil {
			if len(row) != width || count >= part.Rows {
				return errArchive
			}
			for j, v := range row {
				if v == nil {
					args = append(args, nil)
					continue
				}
				size += len(*v)
				if typeFamily(t.Fields[j].Type) == "binary" {
					buf, err := hex.DecodeString(*v)
					if err != nil {
						return errArchive
					}
					args = append(args, buf)
				} else {
					args = append(args, *v)
				}
			}
			count++
		}
		if len(args) > 0 && (len(args) >= limit || size >= 2<<20 || err == io.EOF) {
			if err := writeBatch(ctx, tx, kind, p, args); err != nil {
				return fmt.Errorf("写入失败%s，请检查目标表结构、约束与权限", ddlErrorCode(err))
			}
			progress(count)
			args = args[:0]
			size = 0
		}
		if err == io.EOF {
			break
		}
	}
	if count != part.Rows {
		return errArchive
	}
	return nil
}
