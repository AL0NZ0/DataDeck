package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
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
	err = s.withWorkbenchRows(ctx, q.Text, func(rows *sql.Rows) error {
		return out.collect(rows, q.Limit)
	})
	return out, err
}

// Use the same isolated UTC session as change previews and execution.
// Automatic checks retain the server session defaults used when configured.
func (s *source) withWorkbenchRows(ctx context.Context, stmt string, consume func(*sql.Rows) error) error {
	if s.Info.Kind != "mysql" {
		return s.withRows(ctx, stmt, consume)
	}
	tx, release, err := archiveSnapshot(ctx, s)
	if err != nil {
		return err
	}
	defer release()
	defer tx.Rollback()
	return consumeRows(ctx, tx, stmt, consume)
}

func (s *source) withRows(ctx context.Context, stmt string, consume func(*sql.Rows) error) error {
	var reader sqlQueryer = s.db
	if !s.Info.Demo && s.Info.Kind != "clickhouse" && s.Info.Kind != "doris" {
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return err
		}
		defer tx.Rollback()
		reader = tx
	}
	return consumeRows(ctx, reader, stmt, consume)
}

func consumeRows(ctx context.Context, reader sqlQueryer, stmt string, consume func(*sql.Rows) error) error {
	rows, err := reader.QueryContext(ctx, stmt)
	if err != nil {
		return err
	}
	defer rows.Close()
	return consume(rows)
}

// Scanning into *any would clone every byte slice, including very large
// BLOBs, before the result budget could reject the row. A Scanner can
// inspect the driver's borrowed bytes first. Retain only owned strings.
var errResultCell = errors.New("单行超过 8 MiB，请缩小查询范围")

type resultCell struct {
	dest      *any
	remaining *int
}

func (c *resultCell) Scan(value any) error {
	switch v := value.(type) {
	case []byte:
		if len(v) > *c.remaining {
			return errResultCell
		}
		*c.remaining -= len(v)
		value = string(v)
	case string:
		if len(v) > *c.remaining {
			return errResultCell
		}
		*c.remaining -= len(v)
	}
	*c.dest = value
	return nil
}

func resultScanner(columns int) func(*sql.Rows, []any, int) error {
	var remaining int
	cells := make([]resultCell, columns)
	ptrs := make([]any, columns)
	for i := range cells {
		cells[i].remaining = &remaining
		ptrs[i] = &cells[i]
	}
	return func(rows *sql.Rows, values []any, budget int) error {
		remaining = budget
		for i := range values {
			cells[i].dest = &values[i]
		}
		return rows.Scan(ptrs...)
	}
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
	scan := resultScanner(len(types))
	for rows.Next() {
		if len(out.Rows) >= limit {
			out.Truncated = true
			break
		}
		vals := make([]any, len(types))
		if err = scan(rows, vals, maxResultBytes-out.bytes); err != nil {
			if errors.Is(err, errResultCell) {
				out.Truncated = true
				break
			}
			return err
		}
		if !out.add(vals, limit) {
			break
		}
	}
	if len(out.Rows) == 0 && out.Truncated {
		return errResultCell
	}
	return rows.Err()
}

func (out *result) add(row []any, limit int) bool {
	if len(out.Rows) >= min(limit, maxQueryRows) || len(row) > 512 {
		out.Truncated = true
		return false
	}
	if out.bytes == 0 {
		out.bytes = columnCost(out.Columns)
	}
	cost, ok := prepareCells(row, maxResultBytes-out.bytes, true)
	if !ok {
		out.Truncated = true
		return false
	}
	out.bytes += cost
	out.Rows = append(out.Rows, row)
	return true
}

func columnCost(cols []field) int {
	// Include the result envelope, field keys and possible primary/generated flags.
	n := 512
	for _, col := range cols {
		n += 80 + encodedSize(col.Name) + encodedSize(col.Type)
		if n > maxResultBytes {
			break
		}
	}
	return n
}

// Bound the default JSON encoder's escapes before allocating encoded data.
func encodedSize(s string) int {
	n := len(s)
	if n > maxResultBytes {
		return n
	}
	for _, ch := range s {
		switch ch {
		case '"', '\\', '\n', '\r', '\t', '\f', '\b':
			n++
		case '\u2028', '\u2029':
			n += 3
		case '&', '<', '>':
			n += 5
		default:
			if ch < 32 || ch == utf8.RuneError {
				n += 5
			}
		}
	}
	return n
}

// Arrays, maps and tuples can arrive from columnar drivers. Check their
// aggregate size before encoding. Limit nesting to reject recursive values.
func nestedFits(v reflect.Value, available *int, depth int) bool {
	*available -= 24
	if depth > 24 || *available < 0 {
		return false
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return v.IsNil() || nestedFits(v.Elem(), available, depth+1)
	case reflect.Array, reflect.Slice:
		if v.Len() > *available/24 {
			return false
		}
		for i := 0; i < v.Len(); i++ {
			if !nestedFits(v.Index(i), available, depth+1) {
				return false
			}
		}
	case reflect.Map:
		if v.Len() > *available/48 {
			return false
		}
		iter := v.MapRange()
		for iter.Next() {
			if !nestedFits(iter.Key(), available, depth+1) || !nestedFits(iter.Value(), available, depth+1) {
				return false
			}
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() && !nestedFits(v.Field(i), available, depth+1) {
				return false
			}
		}
	case reflect.String:
		*available -= encodedSize(v.String())
	}
	return *available >= 0
}

func prepareCells(row []any, budget int, asJSON bool) (int, bool) {
	cost := 24 // per-row slice header
	if cost > budget {
		return 0, false
	}
	for i, v := range row {
		cost += 32 // interface, scalar payload and separators
		if cost > budget {
			return 0, false
		}
		switch value := v.(type) {
		case []byte:
			if len(value) > budget-cost {
				return 0, false
			}
			if !utf8.Valid(value) {
				if 7+base64.StdEncoding.EncodedLen(len(value)) > budget-cost {
					return 0, false
				}
				row[i] = "base64:" + base64.StdEncoding.EncodeToString(value)
			} else {
				row[i] = string(value)
			}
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
		case float32:
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				row[i] = fmt.Sprint(value)
			}
		case nil, bool, string, int, int8, int16, int32, uint, uint8, uint16, uint32:
		case fmt.Stringer:
			if rv := reflect.ValueOf(value); rv.Kind() == reflect.Pointer && rv.IsNil() {
				row[i] = nil
			} else {
				row[i] = value.String()
			}
		default:
			left := budget - cost
			if !nestedFits(reflect.ValueOf(v), &left, 0) {
				return 0, false
			}
			if asJSON {
				raw, err := json.Marshal(v)
				if err != nil || len(raw) > budget-cost {
					return 0, false
				}
				row[i] = json.RawMessage(raw)
				cost += len(raw)
			} else {
				row[i] = fmt.Sprint(v)
			}
		}
		if str, ok := row[i].(string); ok {
			if len(str) > budget-cost {
				return 0, false
			}
			if !utf8.ValidString(str) {
				if 7+base64.StdEncoding.EncodedLen(len(str)) > budget-cost {
					return 0, false
				}
				str = "base64:" + base64.StdEncoding.EncodeToString([]byte(str))
				row[i] = str
			}
			if asJSON {
				cost += encodedSize(str)
			} else {
				cost += len(str)
			}
		}
		if cost > budget {
			return 0, false
		}
	}
	return cost, true
}
