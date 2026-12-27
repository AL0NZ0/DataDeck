package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

type query struct {
	Source  string `json:"source"`
	Text    string `json:"text"`
	Limit   int    `json:"limit"`
	Timeout int    `json:"timeout"`
	Token   string `json:"token,omitempty"`
	Confirm string `json:"confirm,omitempty"`
}

type result struct {
	ChangeRequired bool         `json:"changeRequired,omitempty"`
	Columns        []field      `json:"columns"`
	Rows           [][]any      `json:"rows"`
	Elapsed        float64      `json:"elapsed"`
	Truncated      bool         `json:"truncated"`
	Affected       *int64       `json:"affected,omitempty"`
	Token          string       `json:"token,omitempty"`
	KafkaTopic     *kafkaTarget `json:"kafkaTopic,omitempty"`
	bytes          int
}

type challenge struct {
	text    string
	expires time.Time
	kafka   kafkaTarget
}

func (s *source) checkCommandWrite() error {
	if s.Info.Environment == "prod" || !s.Info.Writable || s.Info.Demo {
		return errors.New("当前连接为只读，禁止执行写操作")
	}
	if s.closed.Load() {
		return errConnectionUnavailable
	}
	return nil
}

func (s *source) authorize(q query) (string, error) {
	if err := s.checkCommandWrite(); err != nil {
		return "", err
	}
	if q.Token == "" {
		return s.issueChallenge(challenge{text: q.Text})
	}
	_, err := s.consumeChallenge(q)
	return "", err
}

func (s *source) issueChallenge(ticket challenge) (string, error) {
	s.confirmMu.Lock()
	defer s.confirmMu.Unlock()
	if s.pending == nil {
		s.pending = make(map[string]challenge)
	}
	now := time.Now()
	for key, c := range s.pending {
		if !c.expires.After(now) {
			delete(s.pending, key)
		}
	}
	if len(s.pending) >= 20 {
		return "", errors.New("待确认操作过多，请稍后重试")
	}
	key := rand.Text()
	ticket.expires = now.Add(time.Minute)
	s.pending[key] = ticket
	return key, nil
}

// Consume before the final broker reads. A failed check must never leave a
// confirmation reusable, even if the original topic later reappears.
func (s *source) consumeChallenge(q query) (challenge, error) {
	s.confirmMu.Lock()
	defer s.confirmMu.Unlock()
	c, ok := s.pending[q.Token]
	delete(s.pending, q.Token)
	if !ok || q.Confirm != s.Info.Name || c.text != q.Text || !time.Now().Before(c.expires) {
		return challenge{}, errors.New("确认信息不匹配或已过期，请重新执行")
	}
	return c, nil
}

var leadingComment = regexp.MustCompile(`(?s)^(/\*.*?\*/|--[^\n]*(\n|$))`)
var firstWord = regexp.MustCompile(`^[a-zA-Z]+\b`)
var forbiddenSQL = regexp.MustCompile(`(?i)/\*(!|M!)|\b(OUTFILE|DUMPFILE|LOAD_FILE|LOAD_EXTENSION|SLEEP|BENCHMARK|PG_SLEEP|PG_TERMINATE_BACKEND|PG_CANCEL_BACKEND|PG_READ_FILE|PG_READ_BINARY_FILE|PG_LS_DIR|PG_RELOAD_CONF|PG_ADVISORY_LOCK|GET_LOCK|RELEASE_LOCK|LO_IMPORT|LO_EXPORT|DBLINK|DBLINK_EXEC)\b`)
var mutatingSQL = regexp.MustCompile(`(?i)\b(INSERT|UPDATE|DELETE|REPLACE|MERGE|CREATE|DROP|ALTER|TRUNCATE|CALL|GRANT|REVOKE|COPY|INTO)\b`)

func trimSQLComments(stmt string) (string, error) {
	for {
		m := leadingComment.FindString(stmt)
		if m == "" {
			break
		}
		if strings.HasPrefix(m, "--") && len(m) > 2 && m[2] > ' ' {
			return "", errors.New("请在 -- 注释后加空格")
		}
		stmt = strings.TrimSpace(stmt[len(m):])
	}
	return stmt, nil
}

// This gate narrows the console's command set. The database role remains the permission boundary.
func classifySQL(stmt string) (bool, error) {
	stmt = strings.TrimSpace(stmt)
	if forbiddenSQL.MatchString(stmt) {
		return false, errors.New("命令包含被限制的文件、会话或管理操作")
	}
	var err error
	if stmt, err = trimSQLComments(stmt); err != nil {
		return false, err
	}
	stmt = strings.TrimSpace(strings.TrimSuffix(stmt, ";"))
	if strings.Contains(stmt, ";") || strings.ContainsRune(stmt, 0) {
		return false, errors.New("每次只支持一条 SQL，请选中单条语句运行，正文中不能包含分号")
	}
	switch strings.ToUpper(firstWord.FindString(stmt)) {
	case "SELECT", "WITH", "EXPLAIN", "VALUES", "TABLE":
		if mutatingSQL.MatchString(stmt) {
			return false, errors.New("查询中包含写入或锁定关键字，请使用独立的写语句")
		}
		return false, nil
	case "SHOW", "DESCRIBE", "DESC":
		return false, nil
	case "INSERT", "UPDATE", "DELETE", "REPLACE", "CREATE", "ALTER", "DROP", "TRUNCATE", "MERGE":
		return true, nil
	default:
		return false, errors.New("不支持该语句，请执行单条查询或通过工单提交受支持的 DML")
	}
}

func (s *source) run(ctx context.Context, q query) (result, error) {
	out := result{Columns: []field{}, Rows: [][]any{}}
	if strings.TrimSpace(q.Text) == "" {
		return out, errors.New("命令不能为空")
	}
	if s.Info.Kind == "kafka" {
		cmd, err := parseKafka(q.Text)
		if err != nil {
			return out, err
		}
		if cmd.write {
			return s.kafkaWrite(ctx, q, cmd)
		}
		return s.kafkaExec(ctx, cmd)
	}
	if s.Info.Kind == "elasticsearch" {
		cmd, err := parseElasticsearch(q.Text)
		if err != nil {
			return out, err
		}
		return s.esExec(ctx, cmd)
	}
	if s.Info.Kind == "mongodb" {
		cmd, err := parseMongo(q.Text)
		if err != nil {
			return out, err
		}
		return s.mongoExec(ctx, cmd, q.Limit)
	}
	if s.Info.Kind == "rabbitmq" {
		cmd, err := parseRabbit(q.Text)
		if err != nil {
			return out, err
		}
		return s.rabbitExec(ctx, cmd, q.Limit)
	}
	if s.Info.Kind == "rocketmq" {
		cmd, err := parseRocket(q.Text)
		if err != nil {
			return out, err
		}
		return s.rocketExec(ctx, cmd, q.Limit)
	}
	var write bool
	var args []any
	var err error
	if s.cache != nil {
		args, write, err = parseRedis(q.Text)
	} else {
		write, err = classifySQL(q.Text)
	}
	if err != nil {
		return out, err
	}
	if s.cache != nil {
		if write {
			out.Token, err = s.authorize(q)
			if err != nil || out.Token != "" {
				return out, err
			}
		}
		err = s.redisQuery(ctx, args, q.Limit, &out)
		return out, err
	}
	// The console cannot issue a write token for SQL. Only the change service
	// executes DML, rebuilt from the catalog after approval and backup.
	if write {
		if !eligibleChange(s) {
			return out, errors.New("当前连接为只读，禁止执行写操作")
		}
		if _, err := parseChange(s.Info.Kind, q.Text); err != nil {
			return out, err
		}
		out.ChangeRequired = true
		return out, nil
	}
	err = s.withRows(ctx, q.Text, func(rows *sql.Rows) error {
		return out.collect(rows, q.Limit)
	})
	return out, err
}

func (s *source) withRows(ctx context.Context, stmt string, consume func(*sql.Rows) error) error {
	var reader interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	} = s.db
	if !s.Info.Demo && s.Info.Kind != "clickhouse" && s.Info.Kind != "doris" {
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return err
		}
		defer tx.Rollback()
		reader = tx
	}
	rows, err := reader.QueryContext(ctx, stmt)
	if err != nil {
		return err
	}
	defer rows.Close()
	return consume(rows)
}

func (out *result) collect(rows *sql.Rows, limit int) error {
	types, err := rows.ColumnTypes()
	if err != nil {
		return err
	}
	if len(types) > 512 {
		return errors.New("结果列超过 512，请指定所需字段")
	}
	for _, col := range types {
		out.Columns = append(out.Columns, field{Name: col.Name(), Type: col.DatabaseTypeName()})
	}
	for rows.Next() {
		if len(out.Rows) >= limit {
			out.Truncated = true
			break
		}
		vals := make([]any, len(types))
		ptrs := make([]any, len(types))
		for i := range ptrs {
			ptrs[i] = &vals[i]
		}
		if err = rows.Scan(ptrs...); err != nil {
			return err
		}
		if !out.add(vals, limit) {
			break
		}
	}
	if len(out.Rows) == 0 && out.Truncated {
		return errors.New("单行超过 8 MiB，请缩小查询范围")
	}
	return rows.Err()
}

func (out *result) add(row []any, limit int) bool {
	if len(out.Rows) >= limit {
		out.Truncated = true
		return false
	}
	for i, v := range row {
		switch value := v.(type) {
		case []byte:
			row[i] = string(value)
		case time.Time:
			if value.Location() == time.UTC && value.Nanosecond() == 0 {
				row[i] = value.Format(time.DateTime)
			} else {
				row[i] = value.Format(time.RFC3339Nano)
			}
		case int64:
			if value > 1<<53-1 || value < -(1<<53-1) {
				row[i] = fmt.Sprint(value)
			}
		case uint64:
			if value > 1<<53-1 {
				row[i] = fmt.Sprint(value)
			}
		case float64:
			if math.IsNaN(value) || math.IsInf(value, 0) {
				row[i] = fmt.Sprint(value)
			}
		}
		if stringer, ok := row[i].(fmt.Stringer); ok {
			row[i] = stringer.String()
		}
		if str, ok := row[i].(string); ok {
			if !utf8.ValidString(str) {
				str = "base64:" + base64.StdEncoding.EncodeToString([]byte(str))
				row[i] = str
			}
			out.bytes += len(str)
		}
		out.bytes += 16
		if out.bytes > 8<<20 {
			out.Truncated = true
			return false
		}
	}
	out.Rows = append(out.Rows, row)
	return true
}
