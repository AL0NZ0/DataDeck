package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	exportRows  = 100_000
	exportBytes = 32 << 20
)

var errExportSize = errors.New("表超过 10 万行或 32 MiB，未生成文件，请使用条件查询分批导出")

type exportRequest struct {
	Source    string `json:"source"`
	Namespace string `json:"namespace"`
	Table     string `json:"table"`
}

// Prepare the file before sending headers. A failed query must never look like a complete download.
func exportHandler(h *hub) http.HandlerFunc {
	slot := make(chan struct{}, 1)
	return func(w http.ResponseWriter, r *http.Request) {
		var req exportRequest
		if !decode(w, r, &req) {
			return
		}
		s := h.get(req.Source)
		if s != nil {
			teamTarget(r, grantKey(s)[:12])
		}
		if s == nil || s.db == nil {
			fail(w, 400, errors.New("请选择已连接的 SQL 数据源"))
			return
		}
		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			fail(w, 429, errors.New("已有表正在导出，请稍后重试"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		defer cancel()
		file, n, err := s.exportCSV(ctx, req)
		if err != nil {
			fail(w, 400, err)
			return
		}
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", "attachment; filename=table.csv")
		w.Header().Set("Content-Length", strconv.Itoa(len(file)))
		w.Header().Set("X-Export-Rows", strconv.Itoa(n))
		_, _ = w.Write(file)
	}
}

func (s *source) exportCSV(ctx context.Context, req exportRequest) ([]byte, int, error) {
	tables, err := s.schema(ctx)
	if err != nil {
		return nil, 0, err
	}
	found := false
	for _, t := range tables {
		if t.Name == req.Table && t.Namespace == req.Namespace {
			found = true
			break
		}
	}
	if !found {
		return nil, 0, errors.New("表或视图不存在，请刷新结构")
	}
	mark := "\""
	if s.Info.Kind == "mysql" || s.Info.Kind == "doris" {
		mark = string(rune(96))
	}
	quote := func(v string) string { return mark + strings.ReplaceAll(v, mark, mark+mark) + mark }
	name := quote(req.Table)
	if req.Namespace != "" {
		name = quote(req.Namespace) + "." + name
	}
	stmt := "SELECT * FROM " + name + " LIMIT " + strconv.Itoa(exportRows+1)
	var buf bytes.Buffer
	buf.WriteString("\ufeff")
	writer := csv.NewWriter(&buf)
	count := 0
	err = s.withRows(ctx, stmt, func(rows *sql.Rows) error {
		columns, err := rows.Columns()
		if err != nil {
			return err
		}
		if len(columns) > 512 {
			return errors.New("表超过 512 列，请使用查询导出")
		}
		for i, v := range columns {
			columns[i] = safeCell(v)
		}
		if err = writer.Write(columns); err != nil {
			return err
		}
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		line := make([]string, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		for rows.Next() {
			if count >= exportRows {
				return errExportSize
			}
			if err = rows.Scan(ptrs...); err != nil {
				return err
			}
			var row result
			if !row.add(values, 1) {
				return errors.New("单行超过 8 MiB，请使用查询导出")
			}
			for i, v := range values {
				switch item := v.(type) {
				case nil:
					line[i] = ""
				case string:
					line[i] = safeCell(item)
				default:
					line[i] = fmt.Sprint(v)
				}
			}
			if err = writer.Write(line); err != nil {
				return err
			}
			count++
			if buf.Len() > exportBytes {
				return errExportSize
			}
		}
		return rows.Err()
	})
	if err != nil {
		return nil, 0, err
	}
	writer.Flush()
	if err = writer.Error(); err != nil {
		return nil, 0, err
	}
	if buf.Len() > exportBytes {
		return nil, 0, errExportSize
	}
	return buf.Bytes(), count, nil
}

func safeCell(v string) string {
	trimmed := strings.TrimSpace(v)
	if (len(v) > 0 && strings.ContainsAny(v[:1], "\t\r\n")) || (len(trimmed) > 0 && strings.ContainsAny(trimmed[:1], "=+-@")) {
		return "'" + v
	}
	return v
}
