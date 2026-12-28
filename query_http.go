package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"time"
)

const (
	maxActiveQueries = 4
	maxActiveExports = 1
	maxQueryRows     = 5000
	maxResultBytes   = 8 << 20
	responseChunk    = 32 << 10
	responseTimeout  = 15 * time.Second
)

type queryWorkload struct {
	queries, exports atomic.Int32
	rejected         atomic.Uint64
}

// Hold a slot through the final response write. Slow readers must not
// accumulate in-memory results or on-disk exports behind the DB pool.
func (load *queryWorkload) acquire(w http.ResponseWriter, active *atomic.Int32, limit int32, message string) bool {
	for {
		n := active.Load()
		if n >= limit {
			load.rejected.Add(1)
			w.Header().Set("Retry-After", "1")
			fail(w, http.StatusTooManyRequests, errors.New(message))
			return false
		}
		if active.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// An absolute deadline also bounds a peer that reads a few bytes at a time.
// ResponseController follows the audit writer's Unwrap method.
type responseStream struct {
	ctx context.Context
	w   http.ResponseWriter
}

func startResponse(ctx context.Context, w http.ResponseWriter) responseStream {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(responseTimeout))
	return responseStream{ctx, w}
}

func (s responseStream) Write(p []byte) (int, error) {
	sent := 0
	for len(p) > 0 {
		if err := s.ctx.Err(); err != nil {
			return sent, err
		}
		block := p[:min(responseChunk, len(p))]
		n, err := s.w.Write(block)
		sent += n
		if err != nil {
			return sent, err
		}
		if n != len(block) {
			return sent, io.ErrShortWrite
		}
		p = p[n:]
	}
	return sent, nil
}

func queryHandler(h *hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var q query
		if !decode(w, r, &q) {
			return
		}
		s := h.get(q.Source)
		if !teamIdentity(r).canQuery(s, q) {
			fail(w, 403, teamDenied)
			return
		}
		if s == nil {
			fail(w, 404, errors.New("找不到数据源，请重新连接"))
			return
		}
		teamTarget(r, grantKey(s)[:12])
		if !h.workload.acquire(w, &h.workload.queries, maxActiveQueries, "并发查询已达上限，请稍后重试") {
			return
		}
		defer h.workload.queries.Add(-1)
		if q.Timeout < 1 || q.Timeout > 60 {
			q.Timeout = 15
		}
		if q.Limit < 1 || q.Limit > maxQueryRows {
			q.Limit = 500
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Duration(q.Timeout)*time.Second)
		defer cancel()
		start := time.Now()
		var finish func(bool)
		if s.Info.Kind == "sqlite" {
			finish = s.workbench.begin(q.Text)
		}
		res, err := s.run(ctx, q)
		if finish != nil {
			finish(err != nil)
		}
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			fail(w, 400, err)
			return
		}
		res.Elapsed = float64(time.Since(start).Microseconds()) / 1000
		if len(res.Rows) > q.Limit {
			res.Rows = res.Rows[:q.Limit]
			res.Truncated = true
		}
		if len(res.Rows) == 0 && res.Truncated || len(res.Columns) > 512 || columnCost(res.Columns) > maxResultBytes {
			fail(w, 400, errors.New("结果列或单行超过 8 MiB，请缩小查询范围"))
			return
		}
		writeQueryResult(r.Context(), w, &res)
	}
}

// Shadow the rows in the metadata so new confirmation fields survive
// without ever passing the entire result to encoding/json.
func writeQueryResult(ctx context.Context, w http.ResponseWriter, res *result) {
	meta, err := json.Marshal(struct {
		*result
		Rows any `json:"rows,omitempty"`
	}{result: res})
	if err != nil {
		fail(w, 500, errors.New("无法编码查询结果"))
		return
	}
	if ctx.Err() != nil {
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	out := bufio.NewWriterSize(startResponse(ctx, w), responseChunk)
	if _, err = out.Write(meta[:len(meta)-1]); err != nil {
		return
	}
	if _, err = out.WriteString(`,"rows":[`); err != nil {
		return
	}
	encoder := json.NewEncoder(out)
	for i, row := range res.Rows {
		if ctx.Err() != nil {
			return
		}
		if i != 0 && out.WriteByte(',') != nil {
			return
		}
		if err = encoder.Encode(row); err != nil {
			return
		}
	}
	if _, err = out.WriteString("]}\n"); err == nil {
		_ = out.Flush()
	}
}
