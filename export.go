package main

import (
	"context"
	"database/sql"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	exportRows  = 100_000
	exportBytes = 32 << 20
)

var errExportSize = errors.New("表超过 10 万行或 32 MiB，未生成文件，请使用条件查询分批导出")
var errExportStorage = errors.New("无法准备导出文件，请检查本地状态目录的可用空间和写入权限")

type exportRequest struct {
	Source    string `json:"source"`
	Namespace string `json:"namespace"`
	Table     string `json:"table"`
}

// Prepare the file before sending headers. A failed query must never look like a complete download.
func exportHandler(h *hub) http.HandlerFunc {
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
		if !h.workload.acquire(w, &h.workload.exports, maxActiveExports, "已有表正在导出，请稍后重试") {
			return
		}
		defer h.workload.exports.Add(-1)
		ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		defer cancel()
		var dir string
		if h.jobs != nil && h.jobs.path != "" {
			dir = filepath.Dir(h.jobs.path)
		}
		file, err := s.prepareCSV(ctx, dir, req)
		if err != nil {
			fail(w, 400, err)
			return
		}
		defer file.close()
		if err := ctx.Err(); err != nil {
			fail(w, 400, err)
			return
		}
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", "attachment; filename=table.csv")
		w.Header().Set("Content-Length", strconv.Itoa(file.size))
		w.Header().Set("X-Export-Rows", strconv.Itoa(file.rows))
		w.Header().Set("Cache-Control", "no-store")
		// A short transfer leaves Content-Length unsatisfied. Never append
		// an error payload to an already started download.
		_, _ = io.CopyBuffer(startResponse(r.Context(), w), io.NewSectionReader(file.f, 0, int64(file.size)), make([]byte, responseChunk))
	}
}

type csvFile struct {
	f          *os.File
	remove     string
	size, rows int
}

func (file *csvFile) close() {
	_ = file.f.Close()
	if file.remove != "" {
		_ = os.Remove(file.remove)
	}
}

type csvSink struct {
	ctx  context.Context
	w    io.Writer
	size int
}

func (sink *csvSink) Write(p []byte) (int, error) {
	if err := sink.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) > exportBytes-sink.size {
		return 0, errExportSize
	}
	n, err := sink.w.Write(p)
	sink.size += n
	if err != nil || n != len(p) {
		return n, errExportStorage
	}
	return n, nil
}

func (s *source) prepareCSV(ctx context.Context, dir string, req exportRequest) (*csvFile, error) {
	f, err := os.CreateTemp(dir, ".datadeck-export-*")
	if err != nil {
		return nil, errExportStorage
	}
	file := &csvFile{f: f}
	// CreateTemp uses 0600. Unlink immediately where supported so even
	// process termination won't leave an archive in the state directory.
	if os.Remove(f.Name()) != nil {
		file.remove = f.Name()
	}
	sink := &csvSink{ctx: ctx, w: f}
	file.rows, err = s.writeCSV(ctx, req, sink)
	if err == nil && f.Sync() != nil {
		err = errExportStorage
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		file.close()
		return nil, err
	}
	file.size = sink.size
	return file, nil
}

func (s *source) writeCSV(ctx context.Context, req exportRequest, dst io.Writer) (int, error) {
	tables, err := s.schema(ctx)
	if err != nil {
		return 0, err
	}
	found := false
	for _, t := range tables {
		if t.Name == req.Table && t.Namespace == req.Namespace {
			found = true
			break
		}
	}
	if !found {
		return 0, errors.New("表或视图不存在，请刷新结构")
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
	if _, err = io.WriteString(dst, "\ufeff"); err != nil {
		return 0, err
	}
	writer := csv.NewWriter(dst)
	count := 0
	err = s.withWorkbenchRows(ctx, stmt, func(rows *sql.Rows) error {
		columns, err := rows.Columns()
		if err != nil {
			return err
		}
		if len(columns) > 512 {
			return errors.New("表超过 512 列，请使用查询导出")
		}
		for i, v := range columns {
			if len(v) > maxResultBytes {
				return errExportSize
			}
			columns[i] = safeCell(v)
		}
		if err = writer.Write(columns); err != nil {
			return err
		}
		values := make([]any, len(columns))
		scan := resultScanner(len(columns))
		line := make([]string, len(columns))
		for rows.Next() {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if count >= exportRows {
				return errExportSize
			}
			if err = scan(rows, values, maxResultBytes); err != nil {
				if errors.Is(err, errResultCell) {
					return errResultCell
				}
				return err
			}
			if _, ok := prepareCells(values, maxResultBytes, false); !ok {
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
		}
		return rows.Err()
	})
	if err != nil {
		return 0, err
	}
	writer.Flush()
	if err = writer.Error(); err != nil {
		return 0, err
	}
	return count, nil
}

func safeCell(v string) string {
	trimmed := strings.TrimSpace(v)
	if (len(v) > 0 && strings.ContainsAny(v[:1], "\t\r\n")) || (len(trimmed) > 0 && strings.ContainsAny(trimmed[:1], "=+-@")) {
		return "'" + v
	}
	return v
}
