package main

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// Only fixed read-only views. Diagnostics include object names, so use the
// admin-only route policy instead of serving them through member metrics.
func diagnosticHandler(h *hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if teamIdentity(r).scoped() {
			fail(w, 403, teamDenied)
			return
		}
		id := r.PathValue("source")
		src := h.get(id)
		if src == nil {
			fail(w, 404, errors.New("连接已断开，请重新连接"))
			return
		}
		teamTarget(r, grantKey(src)[:12])
		if !engineSupports(src.Info.Kind, "diagnostics") {
			fail(w, http.StatusBadRequest, errors.New("当前引擎不支持此诊断视图"))
			return
		}
		start := time.Now()
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		var out result
		var err error
		view := r.PathValue("view")
		switch src.Info.Kind {
		case "doris", "clickhouse":
			out, err = diagnosticSQL(ctx, src, view)
		case "elasticsearch":
			out, err = diagnosticES(ctx, src, view)
		case "mongodb":
			out, err = diagnosticMongo(ctx, src, view)
		default:
			err = errors.New("当前引擎不支持此诊断视图")
		}
		if h.get(id) != src {
			fail(w, 409, errors.New("连接已切换，请重新读取"))
			return
		}
		if ctx.Err() != nil {
			fail(w, 408, errors.New("诊断超时或已取消"))
			return
		}
		if err != nil {
			fail(w, 400, err)
			return
		}
		out.Elapsed = float64(time.Since(start)) / float64(time.Millisecond)
		respond(w, 200, out)
	}
}
