package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

type ddlRequest struct {
	Source string      `json:"source"`
	Target string      `json:"target"`
	Tables []selection `json:"tables"`
}
type changeTicket struct {
	kind    string
	request ddlRequest
	digest  [32]byte
	expires time.Time
}
type ddlPreview struct {
	Tables  []ddlTable `json:"tables"`
	Token   string     `json:"token"`
	Expires time.Time  `json:"expires"`
}

func (s *syncService) previewHTTP(w http.ResponseWriter, r *http.Request) {
	var req ddlRequest
	if !decode(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	p, err := s.previewDDL(ctx, req)
	if err != nil {
		fail(w, 400, err)
		return
	}
	respond(w, 200, p)
}

func (s *syncService) applyHTTP(w http.ResponseWriter, r *http.Request) {
	var c syncConfirmation
	if !decode(w, r, &c) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	n, err := s.applyDDL(ctx, c)
	if err != nil {
		fail(w, 409, err)
		return
	}
	respond(w, 200, map[string]int{"created": n})
}

func (s *syncService) previewDDL(ctx context.Context, req ddlRequest) (ddlPreview, error) {
	a, b := s.h.get(req.Source), s.h.get(req.Target)
	plan, digest, err := buildDDL(ctx, a, b, req, nil)
	if err != nil {
		return ddlPreview{}, err
	}
	token, expires, err := s.issueChange(req, a, b, "create", digest)
	return ddlPreview{Tables: plan, Token: token, Expires: expires}, err
}

// Tickets retain a specification and digest, never row values or SQL text.
func (s *syncService) issueChange(req ddlRequest, a, b *source, kind string, digest [32]byte) (string, time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.h.get(req.Source) != a || s.h.get(req.Target) != b {
		return "", time.Time{}, errors.New("连接已更改，请刷新重试")
	}
	now := time.Now()
	if s.changeTickets == nil {
		s.changeTickets = make(map[string]changeTicket)
	}
	for token, t := range s.changeTickets {
		if !now.Before(t.expires) {
			delete(s.changeTickets, token)
		}
	}
	if len(s.changeTickets) >= 64 {
		return "", time.Time{}, errors.New("预览过多，请稍后重试")
	}
	token, expires := rand.Text(), now.Add(5*time.Minute)
	s.changeTickets[token] = changeTicket{kind, req, digest, expires}
	return token, expires, nil
}

// The apply endpoint accepts only an opaque one-time ticket and target alias.
// It cannot be used to submit arbitrary SQL or change the selected tables.
func (s *syncService) claimChange(c syncConfirmation, create bool) (changeTicket, *source, *source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.changeTickets[c.Token]
	delete(s.changeTickets, c.Token)
	a, b := s.h.get(t.request.Source), s.h.get(t.request.Target)
	if !ok || (t.kind == "create") != create || !time.Now().Before(t.expires) || b == nil || c.Confirm != b.Info.Name || s.ctx.Err() != nil {
		return t, nil, nil, errors.New("确认已失效或目标连接名不匹配，请重新预览")
	}
	if create {
		if err := validSyncPair(a, b); err != nil {
			return t, nil, nil, err
		}
	} else if err := validPair(a, b); err != nil {
		// Comparison repair keeps the stricter compare pair validation.
		return t, nil, nil, err
	}
	if s.creating != nil || s.targetBusy(b) {
		return t, nil, nil, errBusy
	}
	if err := s.pendingWrite(b, t.request.Tables); err != nil {
		return t, nil, nil, err
	}
	s.creating = &t.request
	s.wg.Add(1)
	return t, a, b, nil
}
func (s *syncService) releaseChange() {
	s.mu.Lock()
	s.creating = nil
	s.pauseConflicts()
	s.mu.Unlock()
	s.wg.Done()
}
func (s *syncService) applyDDL(ctx context.Context, c syncConfirmation) (int, error) {
	t, a, b, err := s.claimChange(c, true)
	if err != nil {
		return 0, err
	}
	defer s.releaseChange()
	var conn *sql.Conn
	if b.Info.Kind == "mysql" {
		// Escape string literals according to this very session's SQL mode.
		conn, err = b.db.Conn(ctx)
		if err != nil {
			return 0, errors.New("无法打开目标连接")
		}
		defer conn.Close()
	}
	plan, digest, err := buildDDL(ctx, a, b, t.request, conn)
	if err != nil {
		return 0, err
	}
	if digest != t.digest || !time.Now().Before(t.expires) {
		return 0, errors.New("表结构或预览状态已变化，请重新预览")
	}
	tables := make([]selection, len(t.request.Tables))
	for i, sel := range t.request.Tables {
		tables[i] = selection{Name: sel.Name, Namespace: targetNamespace(sel.Namespace, b)}
	}
	return s.trackedWrite(ctx, a, b, t.kind, tables, func() (int, error) {
		if conn != nil {
			return createMySQLTables(ctx, conn, plan)
		}
		writer := b.db
		if b.Info.SyncOnly {
			writer = b.writer
		}
		err := writeTransaction(ctx, writer, func(tx *sql.Tx) error {
			for _, item := range plan {
				for i, stmt := range item.Statements {
					if _, err := tx.ExecContext(ctx, stmt); err != nil {
						return fmt.Errorf("%s 第 %d 条 SQL 失败%s，整批已回滚，请检查权限、字段和索引", item.Name, i+1, ddlErrorCode(err))
					}
				}
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
		return len(plan), nil
	})
}

// MySQL DDL commits implicitly. Validate the entire plan first. Even a
// failure on the first statement may be a lost commit acknowledgement.
func createMySQLTables(ctx context.Context, conn *sql.Conn, plan []ddlTable) (int, error) {
	for _, item := range plan {
		if len(item.Statements) != 1 {
			return 0, errors.New("MySQL 建表计划异常")
		}
	}
	for i, item := range plan {
		if _, err := conn.ExecContext(ctx, item.Statements[0]); err != nil {
			return i, fmt.Errorf("已确认建表 %d 张，%s 建表未获成功确认%s。%w", i, item.Name, ddlErrorCode(err), errWriteUnknown)
		}
	}
	return len(plan), nil
}
func ddlErrorCode(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return "（SQLSTATE " + pg.Code + "）"
	}
	var my *mysql.MySQLError
	if errors.As(err, &my) {
		return fmt.Sprintf("（MySQL %d）", my.Number)
	}
	return ""
}

func buildDDL(ctx context.Context, src, dst *source, req ddlRequest, conn *sql.Conn) ([]ddlTable, [32]byte, error) {
	var zero [32]byte
	if err := validSyncPair(src, dst); err != nil {
		return nil, zero, err
	}
	if len(req.Tables) < 1 || len(req.Tables) > 100 {
		return nil, zero, errors.New("请选择 1 至 100 张缺失的表")
	}
	if err := checkServers(ctx, src, dst); err != nil {
		return nil, zero, err
	}
	from, err := loadTables(ctx, src)
	if err != nil {
		return nil, zero, err
	}
	d := ddlDialect{from: src.Info.Kind, to: dst.Info.Kind}
	existing, err := dst.schema(ctx)
	if err != nil {
		return nil, zero, errors.New("无法获取目标库结构")
	}
	taken := map[string]bool{}
	for _, t := range existing {
		taken[tableKey(t.Namespace, t.Name)] = true
	}
	if _, err := d.sessionMode(ctx, dst, conn); err != nil {
		return nil, zero, err
	}
	var plan []ddlTable
	signature := sha256.New()
	encoder := json.NewEncoder(signature)
	_ = encoder.Encode(req)
	names := map[string]bool{}
	for _, item := range req.Tables {
		t, ok := from[tableKey(item.Namespace, item.Name)]
		if !ok || item.Cursor != "" {
			return nil, zero, errors.New("所选源表不存在或不是普通表，请刷新重试")
		}
		if clickHouseKind(src) {
			if err = validateClickHouseSyncTable(t, dst.Info.Kind); err != nil {
				return nil, zero, fmt.Errorf("%s：%w", tableTitle(t.Namespace, t.Name), err)
			}
		}
		target := table{Name: t.Name, Namespace: targetNamespace(t.Namespace, dst)}
		full := tableTitle(target.Namespace, target.Name)
		key := tableKey(target.Namespace, target.Name)
		if taken[key] {
			return nil, zero, fmt.Errorf("%s 已存在或目标名重复，请刷新后重新选择", full)
		}
		taken[key] = true
		shape, err := readShape(ctx, src, t)
		if err != nil {
			return nil, zero, fmt.Errorf("%s：%w", full, err)
		}
		_ = encoder.Encode(shape)
		var notes []string
		if d.to == "postgres" {
			notes, err = reservePGNames(ctx, dst.db, target, shape, names)
			if err != nil {
				return nil, zero, err
			}
		}
		p, err := d.render(target, shape)
		if err != nil {
			return nil, zero, fmt.Errorf("%s：%w", full, err)
		}
		p.Warnings = append(p.Warnings, notes...)
		plan = append(plan, p)
	}
	_ = encoder.Encode(plan)
	return plan, [32]byte(signature.Sum(nil)), nil
}

// PostgreSQL index names share a schema-wide namespace. MySQL commonly reuses
// the same index name per table. Pick a stable suffix only for actual collisions.
func reservePGNames(ctx context.Context, db *sql.DB, t table, shape ddlShape, taken map[string]bool) ([]string, error) {
	var exists bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)", t.Namespace).Scan(&exists); err != nil || !exists {
		return nil, fmt.Errorf("请先创建或检查目标 schema %s", t.Namespace)
	}
	available := func(name string) (bool, error) {
		if len(name) > 63 || taken[tableKey(t.Namespace, name)] {
			return false, nil
		}
		var used bool
		err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2)", t.Namespace, name).Scan(&used)
		if err != nil {
			return false, errors.New("无法核查目标库对象名")
		}
		return !used, nil
	}
	if ok, err := available(t.Name); err != nil {
		return nil, err
	} else if !ok {
		return nil, fmt.Errorf("目标名 %s 已占用或超长", t.Name)
	}
	taken[tableKey(t.Namespace, t.Name)] = true
	taken[tableKey(t.Namespace, t.Name+"_pkey")] = true
	var notes []string
	for i, idx := range shape.Indexes {
		if idx.Primary {
			continue
		}
		name := idx.Name
		ok, err := available(name)
		if err != nil {
			return nil, err
		}
		if !ok {
			hash := sha256.Sum256([]byte(tableKey(t.Name, idx.Name)))
			name = fmt.Sprintf("idx_%x", hash[:8])
			if ok, err = available(name); err != nil || !ok {
				return nil, errors.New("目标索引重名，请手工处理")
			}
			notes = append(notes, fmt.Sprintf("索引 %s 重名或超长，改为 %s。", idx.Name, name))
			shape.Indexes[i].Name = name
		}
		taken[tableKey(t.Namespace, name)] = true
	}
	return notes, nil
}

func (d *ddlDialect) sessionMode(ctx context.Context, dst *source, conn *sql.Conn) (string, error) {
	if d.to == "mysql" {
		var q interface {
			QueryRowContext(context.Context, string, ...any) *sql.Row
		} = dst.db
		if conn != nil {
			q = conn
		}
		var mode, charset string
		if err := q.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode,@@character_set_client").Scan(&mode, &charset); err != nil || !strings.HasPrefix(charset, "utf8") {
			return "", errors.New("无法确认目标 MySQL 的 UTF-8 会话设置")
		}
		d.noBackslash = strings.Contains(mode, "NO_BACKSLASH_ESCAPES")
		return mode, nil
	}
	return "", nil
}
