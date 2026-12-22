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
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	compareBlockSize = 500
	maxDiffSamples   = 100 // per kind
	maxRepairRows    = 200
	maxRepairSQL     = 2 << 20
)

type differenceField struct {
	Name   string  `json:"name"`
	Source *string `json:"source"`
	Target *string `json:"target"`
}
type differenceRow struct {
	Kind   string            `json:"kind"`
	Key    string            `json:"key"`
	Fields []differenceField `json:"fields"`
}
type dataReport struct {
	SourceRows      int64           `json:"sourceRows"`
	TargetRows      int64           `json:"targetRows"`
	Primary         []string        `json:"primary"`
	Matched         int64           `json:"matched"`
	Missing         int64           `json:"missing"`
	Extra           int64           `json:"extra"`
	Changed         int64           `json:"changed"`
	Blocks          int             `json:"blocks"`
	DifferentBlocks int             `json:"differentBlocks"`
	BlockSize       int             `json:"blockSize"`
	Rows            []differenceRow `json:"rows"`
	DataError       string          `json:"dataError,omitempty"`
}

// Columns are projected in source order, even when the target stores them
// differently. A nil cell is SQL NULL and is distinct from the empty string.
type cells []*string
type comparison struct {
	summaryOnly bool
	src, dst    *source
	from, to    table
	keys        []int
}

// A calendar date, a local timestamp and an instant are not interchangeable.
// Formatting all three using the source type could hide target time components.
func temporalKind(t string) string {
	t = strings.ToLower(t)
	switch {
	case t == "date":
		return "day"
	case strings.Contains(t, "with time zone") || t == "timestamptz":
		return "instant"
	default:
		return "local"
	}
}

func (p *comparison) align() error {
	if len(p.from.Fields) == 0 || len(p.from.Fields) > 512 || len(p.from.Fields) != len(p.to.Fields) {
		return errors.New("字段数量不同或超过 512 列，仅比对行数和结构")
	}
	dest := make(map[string]field)
	for _, f := range p.to.Fields {
		dest[f.Name] = f
	}
	var keys []int
	for i, f := range p.from.Fields {
		g, ok := dest[f.Name]
		if !ok || !compatibleColumn(f.Type, g.Type) {
			return fmt.Errorf("字段 %s 缺失或类型不匹配，仅比对行数和结构", f.Name)
		}
		if typeFamily(f.Type) == "date" && temporalKind(f.Type) != temporalKind(g.Type) {
			return fmt.Errorf("字段 %s 的日期或时区语义不同，仅比对行数和结构", f.Name)
		}
		if f.Primary != g.Primary {
			return errors.New("主键不匹配，仅比对行数和结构")
		}
		if f.Primary {
			switch typeFamily(f.Type) {
			case "int", "text", "uuid", "binary", "date":
				keys = append(keys, i)
			default:
				return fmt.Errorf("主键 %s 的类型暂不支持有序比对，仅比对行数和结构", f.Name)
			}
		}
	}
	if len(keys) == 0 {
		return errors.New("没有主键，仅比对行数和结构")
	}
	p.keys = keys
	return nil
}

func (p *comparison) projection(kind string, t table) string {
	return p.selectFrom(kind, qualified(kind, t))
}

func (p *comparison) selectFrom(kind, from string) string {
	cols := make([]string, len(p.from.Fields))
	for i, f := range p.from.Fields {
		col := identifier(kind, f.Name)
		if kind == "sqlite" && typeFamily(f.Type) == "date" {
			col = "CAST(" + col + " AS TEXT)"
		}
		cols[i] = col
	}
	return "SELECT " + strings.Join(cols, ", ") + " FROM " + from
}

// Use a consistent byte order for textual keys across different collations.
// A stream also checks its own monotonicity so an unexpected collation cannot
// silently turn matching keys into a series of inserts.
func (p *comparison) ordered(kind string, t table) string {
	var order []string
	for _, i := range p.keys {
		f := p.from.Fields[i]
		part := identifier(kind, f.Name)
		if family := typeFamily(f.Type); family == "text" || family == "uuid" {
			switch kind {
			case "postgres":
				part += `::text COLLATE "C"`
			case "mysql":
				part = "CAST(CONVERT(" + part + " USING utf8mb4) AS BINARY)"
			case "sqlite":
				part += " COLLATE BINARY"
			}
		}
		order = append(order, part)
	}
	return p.projection(kind, t) + " ORDER BY " + strings.Join(order, ", ")
}

func normalizeCell(f field, raw any) (*string, error) {
	if raw == nil {
		return nil, nil
	}
	family := typeFamily(f.Type)
	var v string
	switch x := raw.(type) {
	case time.Time:
		switch temporalKind(f.Type) {
		case "instant":
			// Fixed width keeps lexical order for zero/non-zero fractions.
			v = x.UTC().Format("2006-01-02T15:04:05.000000000Z")
		case "day":
			v = x.Format(time.DateOnly)
		default:
			v = x.Format("2006-01-02 15:04:05.999999999")
		}
	case []byte:
		if family == "binary" || strings.HasPrefix(strings.ToLower(f.Type), "bit") {
			v = hex.EncodeToString(x)
		} else {
			v = string(x)
		}
	case float64:
		v = strconv.FormatFloat(x, 'g', -1, 64)
	default:
		v = fmt.Sprint(raw)
	}
	if !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
		return nil, fmt.Errorf("列 %s 含非 UTF-8 或零字节，无法按文本比对", f.Name)
	}
	switch family {
	case "int":
		if _, err := strconv.ParseInt(v, 10, 64); err != nil {
			if _, err := strconv.ParseUint(v, 10, 64); err != nil {
				return nil, errors.New("整数列包含非整数，已停止比对")
			}
		}
	case "decimal":
		// Preserve exact decimal precision, including values beyond float64.
		if strings.Contains(v, ".") && !strings.ContainsAny(v, "Ee") && numberLiteral.MatchString(v) {
			v = strings.TrimSuffix(strings.TrimRight(v, "0"), ".")
		}
	case "date":
		if len(v) > 19 && v[19] == '.' && strings.Trim(v[20:], "0123456789") == "" {
			v = strings.TrimSuffix(strings.TrimRight(v, "0"), ".")
		}
	case "boolean":
		if v == "1" {
			v = "true"
		}
		if v == "0" {
			v = "false"
		}
	}
	return &v, nil
}

type rowScanner interface{ Scan(...any) error }

func (p *comparison) readRow(row rowScanner) (cells, error) {
	values := make([]any, len(p.from.Fields))
	ptrs := make([]any, len(values))
	for i := range values {
		ptrs[i] = &values[i]
	}
	if err := row.Scan(ptrs...); err != nil {
		return nil, errors.New("读取记录失败，请核对列类型和读取权限")
	}
	r := make(cells, len(values))
	for i, raw := range values {
		v, err := normalizeCell(p.from.Fields[i], raw)
		if err != nil {
			return nil, err
		}
		r[i] = v
	}
	for _, i := range p.keys {
		if r[i] == nil {
			return nil, errors.New("主键含 NULL，无法逐行比对")
		}
	}
	return r, nil
}

func (p *comparison) orderKeys(a, b cells) int {
	if a == nil {
		return 1
	}
	if b == nil {
		return -1
	}
	for _, i := range p.keys {
		x, y := *a[i], *b[i]
		if x == y {
			continue
		}
		if typeFamily(p.from.Fields[i].Type) == "int" {
			// Both positive unsigned BIGINT and negative signed keys are valid.
			negativeX, negativeY := x[0] == '-', y[0] == '-'
			if negativeX != negativeY {
				if negativeX {
					return -1
				}
				return 1
			}
			if negativeX {
				x, y = y, x
			}
			if len(x) != len(y) {
				return len(x) - len(y)
			}
		}
		return strings.Compare(x, y)
	}
	return 0
}

func (p *comparison) next(rows *sql.Rows, prev cells) (cells, error) {
	if !rows.Next() {
		if rows.Err() != nil {
			return nil, errors.New("比对读取中断，未生成部分结果")
		}
		return nil, nil
	}
	r, err := p.readRow(rows)
	if err == nil && prev != nil && p.orderKeys(prev, r) >= 0 {
		return nil, errors.New("主键排序不一致或重复，已停止比对")
	}
	return r, err
}

func clipped(v *string) *string {
	if v == nil {
		return nil
	}
	s := *v
	n := 0
	for i := range s {
		if n == 160 {
			s = s[:i] + "…"
			break
		}
		n++
	}
	return &s
}
func sameCell(a, b *string) bool { return a == b || a != nil && b != nil && *a == *b }
func (p *comparison) sample(kind string, a, b cells) differenceRow {
	r := differenceRow{Kind: kind, Fields: []differenceField{}}
	values := a
	if a == nil {
		values = b
	}
	var key []string
	for _, i := range p.keys {
		key = append(key, p.from.Fields[i].Name+"="+*clipped(values[i]))
	}
	r.Key = strings.Join(key, ", ")
	for i, f := range p.from.Fields {
		var x, y *string
		if a != nil {
			x = a[i]
		}
		if b != nil {
			y = b[i]
		}
		if a != nil && b != nil && sameCell(x, y) {
			continue
		}
		r.Fields = append(r.Fields, differenceField{f.Name, clipped(x), clipped(y)})
		if len(r.Fields) >= 12 {
			break
		}
	}
	return r
}

func snapshot(ctx context.Context, s *source) (*sql.Tx, error) {
	options := &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead}
	if s.Info.Kind == "sqlite" {
		options = nil
	} // demo readers use query_only
	tx, err := s.db.BeginTx(ctx, options)
	if err != nil {
		return nil, errors.New("无法开启比对快照，请检查连接和权限")
	}
	return tx, nil
}

// Merge two read-only snapshots in key order. Block boundaries count the
// union of keys, so a missing row never shifts all subsequent blocks.
// The callback is only used for a bounded, independently confirmed repair.
func (p *comparison) scan(ctx context.Context, capture func(cells, cells) error) (dataReport, error) {
	r := dataReport{Rows: []differenceRow{}, Primary: []string{}, BlockSize: compareBlockSize}
	left, err := snapshot(ctx, p.src)
	if err != nil {
		return r, err
	}
	defer left.Rollback()
	right, err := snapshot(ctx, p.dst)
	if err != nil {
		return r, err
	}
	defer right.Rollback()
	if err := p.align(); err != nil {
		r.DataError = err.Error()
		if left.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+qualified(p.src.Info.Kind, p.from)).Scan(&r.SourceRows) != nil ||
			right.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+qualified(p.dst.Info.Kind, p.to)).Scan(&r.TargetRows) != nil {
			return r, errors.New("无法读取行数，请检查权限")
		}
		return r, nil
	}
	for _, i := range p.keys {
		r.Primary = append(r.Primary, p.from.Fields[i].Name)
	}
	l, err := left.QueryContext(ctx, p.ordered(p.src.Info.Kind, p.from))
	if err != nil {
		return r, errors.New("无法按主键读取源表，请检查字段和权限")
	}
	defer l.Close()
	t, err := right.QueryContext(ctx, p.ordered(p.dst.Info.Kind, p.to))
	if err != nil {
		return r, errors.New("无法按主键读取目标表，请检查字段和权限")
	}
	defer t.Close()
	a, err := p.next(l, nil)
	if err != nil {
		return r, err
	}
	b, err := p.next(t, nil)
	if err != nil {
		return r, err
	}
	sourceHash, targetHash := sha256.New(), sha256.New()
	srcEncoder, dstEncoder := json.NewEncoder(sourceHash), json.NewEncoder(targetHash)
	inBlock := 0
	finishBlock := func() {
		r.Blocks++
		if !slices.Equal(sourceHash.Sum(nil), targetHash.Sum(nil)) {
			r.DifferentBlocks++
		}
		sourceHash.Reset()
		targetHash.Reset()
		inBlock = 0
	}
	for a != nil || b != nil {
		cmp := p.orderKeys(a, b)
		x, y := a, b
		if cmp > 0 {
			x = nil
		} else if cmp < 0 {
			y = nil
		}
		if x != nil {
			r.SourceRows++
			_ = srcEncoder.Encode(x)
		}
		if y != nil {
			r.TargetRows++
			_ = dstEncoder.Encode(y)
		}
		switch {
		case x == nil:
			r.Extra++
			if !p.summaryOnly && r.Extra <= maxDiffSamples {
				r.Rows = append(r.Rows, p.sample("extra", x, y))
			}
		case y == nil:
			r.Missing++
			if !p.summaryOnly && r.Missing <= maxDiffSamples {
				r.Rows = append(r.Rows, p.sample("missing", x, y))
			}
		case !slices.EqualFunc(x, y, sameCell):
			r.Changed++
			if !p.summaryOnly && r.Changed <= maxDiffSamples {
				r.Rows = append(r.Rows, p.sample("changed", x, y))
			}
		default:
			r.Matched++
			x = nil // no repair needed
		}
		if capture != nil && x != nil && r.Missing+r.Changed <= maxRepairRows {
			if err := capture(x, y); err != nil {
				return r, err
			}
		}
		inBlock++
		if inBlock == compareBlockSize {
			finishBlock()
		}
		if cmp <= 0 {
			a, err = p.next(l, a)
			if err != nil {
				return r, err
			}
		}
		if cmp >= 0 {
			b, err = p.next(t, b)
			if err != nil {
				return r, err
			}
		}
	}
	if inBlock > 0 {
		finishBlock()
	}
	return r, ctx.Err()
}
