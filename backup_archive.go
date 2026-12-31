package main

import (
	"archive/zip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const archiveVersion = 1

type backupTable struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Rows      int64  `json:"rows"`
}
type backupEntry struct {
	ID          string        `json:"id"`
	SourceName  string        `json:"sourceName"`
	Kind        string        `json:"kind"`
	Demo        bool          `json:"demo"`
	Created     time.Time     `json:"created"`
	Scope       string        `json:"scope"`
	Trigger     string        `json:"trigger"`
	PlanID      string        `json:"planId,omitempty"`
	Tables      []backupTable `json:"tables"`
	Rows        int64         `json:"rows"`
	Bytes       int64         `json:"bytes"`
	SHA256      string        `json:"sha256"`
	Local       bool          `json:"local"`
	Remote      bool          `json:"remote"`
	LocalCheck  *backupCheck  `json:"localCheck,omitempty"`
	RemoteCheck *backupCheck  `json:"remoteCheck,omitempty"`
	RemoteError string        `json:"remoteError,omitempty"`
	RemoteRef   string        `json:"remoteRef,omitempty"` // private catalog only
}
type archiveTable struct {
	Table table
	Shape ddlShape
	Rows  int64
	Sum   [32]byte
}
type archiveManifest struct {
	Version  int
	ID, Kind string
	Demo     bool
	Tables   []archiveTable
}

var errArchive = errors.New("备份文件缺失、格式不受支持或校验失败")
var errBackupDisk = errors.New("备份文件保存失败，请检查目录权限和磁盘空间")
var errClickHouseBackup = errors.New("ClickHouse 暂不支持备份归档与恢复：无一致性事务快照，且未启用写入恢复")
var errDorisBackup = errors.New("SelectDB / Doris 暂不支持备份归档与恢复：不提供一致性事务快照")
var errElasticsearchBackup = errors.New("Elasticsearch 暂不支持备份归档与恢复：当前仅支持只读查询与命令控制台")
var errMongoBackup = errors.New("MongoDB 暂不支持备份归档与恢复：当前仅支持只读查询与命令控制台")
var errRabbitBackup = errors.New("RabbitMQ 暂不支持备份归档与恢复：当前仅支持只读查询与命令控制台")
var errRocketBackup = errors.New("RocketMQ 暂不支持备份归档与恢复：当前仅支持只读查询与命令控制台")

func (b *backupService) path(id string) string { return filepath.Join(b.dir, id+".ddbak") }

func archiveRelation(kind string, t table) string {
	if kind == "postgres" {
		return "ONLY " + qualified(kind, t)
	}
	return qualified(kind, t)
}

// A MySQL TIMESTAMP is converted using the session time zone on both reads
// and writes. Workbench reads, change orders and archives share UTC. Discard
// these connections so sync and background tasks retain the server default.
func archiveConnection(ctx context.Context, db *sql.DB, kind string) (*sql.Conn, func(), error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, errors.New("无法建立数据库会话")
	}
	closeConn := func() {
		if kind == "mysql" {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = conn.Close()
	}
	if kind == "mysql" {
		if _, err := conn.ExecContext(ctx, "SET SESSION time_zone = '+00:00'"); err != nil {
			closeConn()
			return nil, nil, errors.New("无法设置 MySQL 会话为 UTC")
		}
	}
	return conn, closeConn, nil
}

func archiveSnapshot(ctx context.Context, src *source) (*sql.Tx, func(), error) {
	if src.Info.Kind != "mysql" {
		tx, err := snapshot(ctx, src)
		return tx, func() {}, err
	}
	conn, closeConn, err := archiveConnection(ctx, src.db, src.Info.Kind)
	if err != nil {
		return nil, nil, err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		closeConn()
		return nil, nil, errors.New("无法开启 MySQL 只读快照")
	}
	return tx, closeConn, nil
}

// A parent DELETE can also delete rows with child-only columns. A row
// security policy can hide rows even when the table itself is visible.
func checkPGArchiveTable(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, t table) error {
	var safe bool
	err := q.QueryRowContext(ctx, `SELECT c.relkind='r' AND NOT c.relrowsecurity AND NOT c.relhasrules
		AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhparent=c.oid OR i.inhrelid=c.oid)
		FROM pg_catalog.pg_class c WHERE c.oid=$1::regclass`, qualified("postgres", t)).Scan(&safe)
	if err != nil || !safe {
		return fmt.Errorf("%s 无法确认为独立普通表，不支持继承、分区、规则或行级安全策略", tableTitle(t.Namespace, t.Name))
	}
	return nil
}

func chooseTables(ctx context.Context, src *source, scope string, items []selection) ([]table, error) {
	if clickHouseKind(src) {
		return nil, errClickHouseBackup
	}
	if dorisKind(src) {
		return nil, errDorisBackup
	}
	if elasticsearchKind(src) {
		return nil, errElasticsearchBackup
	}
	if mongodbKind(src) {
		return nil, errMongoBackup
	}
	if rabbitKind(src) {
		return nil, errRabbitBackup
	}
	if rocketKind(src) {
		return nil, errRocketBackup
	}
	if !src.supportsDB("backup") {
		return nil, errors.New("请选择已连接的 SQL 库")
	}
	list, err := src.schema(ctx)
	if err != nil {
		return nil, errors.New("无法读取备份范围，请核对连接和权限")
	}
	index := map[string]table{}
	var out []table
	for _, t := range list {
		if t.View {
			continue
		}
		index[tableKey(t.Namespace, t.Name)] = t
		if scope == "all" {
			out = append(out, t)
		}
	}
	switch scope {
	case "selected":
		for _, sel := range items {
			key := tableKey(sel.Namespace, sel.Name)
			t, ok := index[key]
			if !ok || sel.Cursor != "" {
				return nil, errors.New("所选表不存在或重复，请刷新列表")
			}
			delete(index, key)
			out = append(out, t)
		}
	case "all":
		if len(items) > 0 {
			return nil, errors.New("整库备份不能附带选表条件")
		}
	default:
		return nil, errors.New("不支持的备份范围")
	}
	if len(out) == 0 {
		return nil, errors.New("未选择可备份的普通表")
	}
	for _, t := range out {
		if src.Info.Kind == "mysql" && t.Engine != "InnoDB" {
			return nil, fmt.Errorf("%s 非 InnoDB，无法保证一致快照", t.Name)
		}
		if src.Info.Kind == "postgres" {
			if err := checkPGArchiveTable(ctx, src.db, t); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// Order-independent row fingerprint. The addition is modulo 2^256, so
// duplicate rows contribute separately, even for tables without a key.
func addRowFingerprint(sum *[32]byte, encoded []byte) {
	hash := sha256.Sum256(encoded)
	var carry uint16
	for i := len(sum) - 1; i >= 0; i-- {
		v := uint16(sum[i]) + uint16(hash[i]) + carry
		sum[i] = byte(v)
		carry = v >> 8
	}
}

// Store typed values as JSON arrays of nullable strings. Binary columns use
// hexadecimal, integers and decimals are kept out of floating-point JSON.
func archiveRows(ctx context.Context, tx *sql.Tx, kind string, t table, output io.Writer, lock bool, progress func(int64)) (int64, [32]byte, error) {
	var sum [32]byte
	p := comparison{from: t}
	query := p.selectFrom(kind, archiveRelation(kind, t))
	if kind == "postgres" {
		if err := checkPGArchiveTable(ctx, tx, t); err != nil {
			return 0, sum, err
		}
	}
	if lock && kind == "mysql" {
		query += " FOR UPDATE"
	}
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return 0, sum, errors.New("无法读取表数据，请检查读权限")
	}
	defer rows.Close()
	var n int64
	for rows.Next() {
		row, err := p.readRow(rows)
		if err != nil {
			return 0, sum, err
		}
		buf, err := json.Marshal(row)
		if err != nil {
			return 0, sum, errArchive
		}
		addRowFingerprint(&sum, buf)
		if output != nil {
			if _, err = output.Write(append(buf, '\n')); err != nil {
				return 0, sum, errBackupDisk
			}
		}
		n++
		if progress != nil && n%200 == 0 {
			progress(n)
		}
	}
	if rows.Err() != nil || ctx.Err() != nil {
		return 0, sum, errors.New("读取中断，备份未完成")
	}
	return n, sum, nil
}

// Use ordinal entry names. Database identifiers never become path components.
func dataMember(i int) string { return fmt.Sprintf("tables/%06d.jsonl", i) }

func (b *backupService) archive(ctx context.Context, src *source, req backupRequest, trigger, planID string) (backupEntry, error) {
	var empty backupEntry
	tables, err := chooseTables(ctx, src, req.Scope, req.Tables)
	if err != nil {
		return empty, err
	}
	info := backupEntry{ID: rand.Text(), SourceName: src.Info.Name, Kind: src.Info.Kind, Demo: src.Info.Demo, Created: time.Now(), Trigger: trigger, Scope: req.Scope, Local: true, PlanID: planID}
	m := archiveManifest{ID: info.ID, Kind: info.Kind, Demo: info.Demo, Version: archiveVersion}
	// Catalog reads precede the snapshot, so even a single-connection
	// SQLite demo never waits for a second connection it cannot acquire.
	d := ddlDialect{from: info.Kind, to: info.Kind}
	for _, t := range tables {
		shape, err := readShape(ctx, src, t)
		if err != nil {
			return empty, fmt.Errorf("%s：%w", t.Name, err)
		}
		for _, f := range t.Fields {
			if strings.HasPrefix(strings.ToLower(f.Type), "bit") {
				return empty, fmt.Errorf("%s.%s 含不支持的位字段", t.Name, f.Name)
			}
		}
		if _, err := d.render(t, shape); err != nil {
			return empty, fmt.Errorf("%s 无法生成可恢复的结构：%w", t.Name, err)
		}
		m.Tables = append(m.Tables, archiveTable{Table: t, Shape: shape})
	}
	if err = os.MkdirAll(b.dir, 0700); err != nil {
		return empty, errBackupDisk
	}
	file, err := os.CreateTemp(b.dir, ".writing-*")
	if err != nil {
		return empty, errBackupDisk
	}
	defer os.Remove(file.Name())
	defer file.Close()
	sum := sha256.New()
	z := zip.NewWriter(io.MultiWriter(file, sum))
	tx, release, err := archiveSnapshot(ctx, src)
	if err != nil {
		return empty, err
	}
	defer release()
	defer tx.Rollback()
	for i := range m.Tables {
		part := &m.Tables[i]
		t := part.Table
		label := tableTitle(t.Namespace, t.Name)
		write, err := z.Create(dataMember(i))
		if err != nil {
			return empty, errBackupDisk
		}
		progress := func(n int64) { b.progress(label, info.Rows+n) }
		progress(0)
		part.Rows, part.Sum, err = archiveRows(ctx, tx, info.Kind, t, write, false, progress)
		if err != nil {
			return empty, fmt.Errorf("%s：%w", label, err)
		}
		progress(part.Rows)
		info.Tables = append(info.Tables, backupTable{t.Name, t.Namespace, part.Rows})
		info.Rows += part.Rows
	}
	if err = tx.Rollback(); err != nil {
		return empty, errors.New("无法正常结束只读快照")
	}
	// Refuse a concurrent schema change instead of publishing stale metadata.
	for _, part := range m.Tables {
		latest, err := readShape(ctx, src, part.Table)
		if err != nil || !sameShape(latest, part.Shape) {
			return empty, errors.New("备份期间表结构变化，未发布归档")
		}
	}
	w, err := z.Create("manifest.json")
	if err != nil || json.NewEncoder(w).Encode(m) != nil || z.Close() != nil || file.Sync() != nil {
		return empty, errBackupDisk
	}
	stat, err := file.Stat()
	if err != nil || file.Close() != nil {
		return empty, errBackupDisk
	}
	info.Bytes = stat.Size()
	info.SHA256 = fmt.Sprintf("%x", sum.Sum(nil))
	if ctx.Err() != nil {
		return empty, errors.New("备份已取消")
	}
	verified, check, err := inspectBackup(ctx, file.Name(), info, nil)
	if err != nil {
		return empty, err
	}
	info.LocalCheck = check
	verified.Close()
	if os.Rename(file.Name(), b.path(info.ID)) != nil {
		return empty, errBackupDisk
	}
	return info, nil
}

func sameShape(a, b ddlShape) bool {
	return slices.Equal(a.Columns, b.Columns) && slices.EqualFunc(a.Indexes, b.Indexes, func(x, y ddlIndex) bool {
		return x.Name == y.Name && x.Primary == y.Primary && x.Unique == y.Unique && x.Method == y.Method && x.Invisible == y.Invisible && x.NullsEqual == y.NullsEqual && slices.Equal(x.Parts, y.Parts)
	})
}

func verifyBackup(ctx context.Context, path string, entry backupEntry) (*os.File, error) {
	f, _, err := inspectBackup(ctx, path, entry, nil)
	return f, err
}

// Check the same file descriptor we will serve or restore. Only a known
// length or checksum mismatch is corruption. I/O errors remain unknown.
func inspectBackup(ctx context.Context, path string, entry backupEntry, previous *backupCheck) (*os.File, *backupCheck, error) {
	info, status := archiveMetadata(path, entry.Bytes)
	if status != "" {
		return nil, checkedBackup(previous, status, info), errArchive
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, checkedBackup(previous, checkUnknown, info), errArchive
	}
	fail := func(status string) (*os.File, *backupCheck, error) {
		f.Close()
		if err := ctx.Err(); err != nil {
			return nil, checkedBackup(previous, checkUnknown, info), err
		}
		return nil, checkedBackup(previous, status, info), errArchive
	}
	sum := sha256.New()
	buf := make([]byte, 128<<10)
	reader := io.LimitReader(f, entry.Bytes)
	for {
		if ctx.Err() != nil {
			return fail(checkUnknown)
		}
		n, err := reader.Read(buf)
		sum.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			return fail(checkUnknown)
		}
	}
	after, err := f.Stat()
	if err != nil || !sameArchiveFile(info, after) {
		return fail(checkUnknown)
	}
	if fmt.Sprintf("%x", sum.Sum(nil)) != entry.SHA256 {
		return fail(checkCorrupt)
	}
	if _, err = f.Seek(0, 0); err != nil {
		return fail(checkUnknown)
	}
	return f, checkedBackup(previous, checkVerified, info), nil
}

func openArchive(ctx context.Context, path string, entry backupEntry) (*os.File, *zip.Reader, archiveManifest, error) {
	var m archiveManifest
	f, err := verifyBackup(ctx, path, entry)
	if err != nil {
		return nil, nil, m, err
	}
	z, err := zip.NewReader(f, entry.Bytes)
	if err == nil && len(z.File) == len(entry.Tables)+1 {
		r, err := z.Open("manifest.json")
		if err == nil {
			defer r.Close()
			if json.NewDecoder(r).Decode(&m) == nil && m.ID == entry.ID && m.Version == archiveVersion && m.Demo == entry.Demo && m.Kind == entry.Kind && len(m.Tables) == len(entry.Tables) {
				return f, z, m, nil
			}
		}
	}
	f.Close()
	return nil, nil, m, errArchive
}
