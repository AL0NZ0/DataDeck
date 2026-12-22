package main

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
)

type compareRequest struct {
	Source string    `json:"source"`
	Target string    `json:"target"`
	Table  selection `json:"table"`
}
type repairRequest struct {
	compareRequest
	Kind string `json:"kind"`
}
type comparisonResult struct {
	dataReport
	Schema          schemaReport `json:"schema"`
	SchemaError     string       `json:"schemaError,omitempty"`
	CanRepairData   bool         `json:"canRepairData"`
	CanRepairSchema bool         `json:"canRepairSchema"`
	RepairWarning   string       `json:"repairWarning,omitempty"`
	Elapsed         float64      `json:"elapsed"`
}

func openComparison(ctx context.Context, a, b *source, sel selection) (*comparison, error) {
	if err := validReadPair(a, b); err != nil {
		return nil, err
	}
	if sel.Name == "" || sel.Cursor != "" {
		return nil, errors.New("请选择一张源表")
	}
	if err := checkServers(ctx, a, b); err != nil {
		return nil, err
	}
	src, err := loadTables(ctx, a)
	if err != nil {
		return nil, err
	}
	dst, err := loadTables(ctx, b)
	if err != nil {
		return nil, err
	}
	from, ok := src[tableKey(sel.Namespace, sel.Name)]
	if !ok {
		return nil, errors.New("源表不存在或不是普通表，请刷新后重试")
	}
	to, ok := dst[tableKey(targetNamespace(from.Namespace, b), from.Name)]
	if !ok {
		return nil, errors.New("目标库缺少同名表，请先在数据同步中预览并确认建表")
	}
	return &comparison{src: a, dst: b, from: from, to: to}, nil
}

func (s *syncService) compare(ctx context.Context, req compareRequest) (comparisonResult, error) {
	var out comparisonResult
	start := time.Now()
	a, b := s.h.get(req.Source), s.h.get(req.Target)
	p, err := openComparison(ctx, a, b, req.Table)
	if err != nil {
		return out, err
	}
	d := ddlDialect{from: a.Info.Kind, to: b.Info.Kind}
	mode, err := d.sessionMode(ctx, b, nil)
	if err == nil {
		out.Schema, err = compareSchema(ctx, a, b, p.from, p.to, d)
	}
	if err != nil {
		out.SchemaError = err.Error()
		out.Schema = schemaReport{Changes: []schemaChange{}, Warnings: []string{}}
	}
	out.dataReport, err = p.scan(ctx, nil)
	if err != nil {
		return out, err
	}
	switch {
	case validPair(a, b) != nil:
		out.RepairWarning = "目标连接只读，仅允许比对"
	case out.SchemaError != "":
		out.RepairWarning = "结构未完整核实，已禁用自动修复"
	case d.to == "mysql" && (p.to.Engine != "InnoDB" || !strings.Contains(mode, "STRICT_")):
		out.RepairWarning = "MySQL 修复要求 InnoDB 和严格 SQL 模式"
	default:
		out.CanRepairSchema = len(out.Schema.Statements) > 0
		if out.DataError == "" && out.Changed+out.Missing > 0 {
			if err := p.checkRepair(ctx); err != nil {
				out.RepairWarning = err.Error()
			} else {
				out.CanRepairData = true
			}
		}
	}
	out.Schema.Statements = nil // SQL is returned only by a fresh preview.
	out.Elapsed = float64(time.Since(start).Microseconds()) / 1000
	return out, nil
}

func (s *syncService) compareRoutes(mux *http.ServeMux) {
	route := func(path string, action func(context.Context, http.ResponseWriter, *http.Request) (any, error)) {
		mux.HandleFunc("POST /api/sync/compare"+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
			defer cancel()
			v, err := action(ctx, w, r)
			if err != nil {
				if ctx.Err() != nil && path != "/apply" {
					err = ctx.Err()
					if errors.Is(err, context.DeadlineExceeded) {
						err = errors.New("比对超过 60 秒，未生成部分结果。请检查主键索引或在低峰期重试")
					}
				}
				fail(w, 409, err)
			} else if v != nil {
				respond(w, 200, v)
			}
		})
	}
	route("", func(ctx context.Context, w http.ResponseWriter, r *http.Request) (any, error) {
		var req compareRequest
		if !decode(w, r, &req) {
			return nil, nil
		}
		return s.compare(ctx, req)
	})
	route("/preview", func(ctx context.Context, w http.ResponseWriter, r *http.Request) (any, error) {
		var req repairRequest
		if !decode(w, r, &req) {
			return nil, nil
		}
		return s.previewRepair(ctx, req)
	})
	route("/apply", func(ctx context.Context, w http.ResponseWriter, r *http.Request) (any, error) {
		var c syncConfirmation
		if !decode(w, r, &c) {
			return nil, nil
		}
		n, err := s.applyRepair(ctx, c)
		return map[string]int{"affected": n}, err
	})
}
