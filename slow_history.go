package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// MySQL supplies DIGEST. PostgreSQL counters are scoped by userid/queryid:
// subtract per user before merging the same normalized query across users.
// Never hash SQL text, masked labels or the PostgreSQL user ID.
func slowFingerprint(key string) string {
	engine := "mysql"
	if _, digest, ok := strings.Cut(key, "/"); ok {
		engine, key = "postgres", digest
	}
	if key == "" || key == "0" {
		return ""
	}
	sum := sha256.Sum256([]byte(engine + "\x00" + key))
	return hex.EncodeToString(sum[:12])
}

type slowFilter struct {
	window  time.Duration
	sort    string
	minMS   float64
	summary bool
}

func slowOptions(q url.Values) (slowFilter, error) {
	var f slowFilter
	switch q.Get("range") {
	case "24h", "":
		f.window = 24 * time.Hour
	case "7d":
		f.window = 7 * 24 * time.Hour
	case "30d":
		f.window = 30 * 24 * time.Hour
	default:
		return f, errors.New("仅支持 24h、7d 和 30d")
	}
	switch q.Get("summary") {
	case "":
	case "1":
		f.summary = true
	default:
		return f, errors.New("汇总模式仅支持 summary=1")
	}
	f.sort = q.Get("sort")
	switch f.sort {
	case "", "total", "avg", "calls", "peak":
	default:
		return f, errors.New("不支持该排序方式")
	}
	if raw := q.Get("minMs"); raw != "" {
		ms, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(ms) || math.IsInf(ms, 0) || ms < 0 {
			return f, errors.New("平均耗时下限必须是非负数")
		}
		f.minMS = ms
	}
	return f, nil
}

type slowRow struct {
	statementCost
	PeakMS    float64   `json:"peakMs"`
	Intervals int       `json:"intervals"`
	Last      time.Time `json:"last"`
}

// The overview returns these counts only. Never send statement labels,
// fingerprints, or collection error text to the overview.
type slowSummary struct {
	Intervals  int     `json:"intervals"`
	Unkeyed    int     `json:"unkeyed"`
	Matched    int     `json:"matched"`
	WorstAvgMS float64 `json:"worstAvgMs"`
	HasWarning bool    `json:"hasWarning"`
}

type slowReport struct {
	Enabled    bool       `json:"enabled"`
	Samples    int        `json:"samples"`
	Intervals  int        `json:"intervals"`
	Unkeyed    int        `json:"unkeyed"`
	Latest     *time.Time `json:"latest,omitempty"`
	Warning    string     `json:"warning,omitempty"`
	Matched    int        `json:"matched"`
	Rows       []slowRow  `json:"rows"`
	worstAvgMS float64
}

// Bound the working set even for sources with constant churn in the top 20.
// Fail explicitly instead of publishing a partial ranking as the global top.
const slowMaxFingerprints = 32768

var slowTooMany = errors.New("该区间指纹过多，请缩短查询时间范围")

func (s *performanceService) slowReport(ctx context.Context, key string, now time.Time, f slowFilter) (slowReport, error) {
	out := slowReport{Rows: []slowRow{}}
	start := now.Add(-f.window)
	rows, err := s.db.QueryContext(ctx, "SELECT data FROM samples WHERE source=? AND at BETWEEN ? AND ? ORDER BY at", key, start.UnixMilli(), now.UnixMilli())
	if err != nil {
		return out, historyFailure
	}
	defer rows.Close()
	totals := map[string]slowRow{}
	for rows.Next() {
		var raw []byte
		var m measurement
		if rows.Scan(&raw) != nil || json.Unmarshal(raw, &m) != nil {
			return out, historyFailure
		}
		if m.At.Before(start) || m.At.After(now) {
			continue
		}
		out.Samples++
		out.Latest = &m.At
		out.Warning = strings.Join(strings.Fields(m.Issues["connection"]+" "+m.Issues["slow"]+" "+m.Issues["timeout"]), " ")
		if m.Since.Before(start) || !m.Since.Before(m.At) || m.At.Sub(m.Since) > 2*historyPeriod {
			continue
		}
		// Multiple PostgreSQL users can have the same fingerprint. Merge
		// their deltas within this interval before calculating its mean.
		interval := map[string]statementCost{}
		for _, c := range m.Costs {
			if c.Fingerprint == "" {
				out.Unkeyed++
				continue
			}
			if c.Calls == 0 || c.MS < 0 {
				continue
			}
			v := interval[c.Fingerprint]
			v.Fingerprint = c.Fingerprint
			if v.Shape == "" || c.Shape < v.Shape {
				v.Shape = c.Shape
			}
			v.Calls += c.Calls
			v.MS += c.MS
			interval[c.Fingerprint] = v
		}
		if len(interval) > 0 {
			out.Intervals++
		}
		for id, c := range interval {
			v := totals[id]
			v.Fingerprint, v.Shape = id, c.Shape
			v.Calls += c.Calls
			v.MS += c.MS
			v.PeakMS = max(v.PeakMS, c.MS/float64(c.Calls))
			v.Intervals++
			v.Last = m.At
			totals[id] = v
			if len(totals) > slowMaxFingerprints {
				return out, slowTooMany
			}
		}
	}
	if rows.Err() != nil {
		return out, historyFailure
	}
	// Filter and count all fingerprints before applying any ranking limit.
	for _, row := range totals {
		avg := row.MS / float64(row.Calls)
		if avg < f.minMS {
			continue
		}
		out.Matched++
		out.worstAvgMS = max(out.worstAvgMS, avg)
		if !f.summary {
			out.Rows = append(out.Rows, row)
		}
	}
	if f.summary {
		return out, nil
	}
	slices.SortFunc(out.Rows, func(a, b slowRow) int {
		order := cmp.Compare(b.MS, a.MS)
		switch f.sort {
		case "avg":
			order = cmp.Compare(b.MS/float64(b.Calls), a.MS/float64(a.Calls))
		case "calls":
			order = cmp.Compare(b.Calls, a.Calls)
		case "peak":
			order = cmp.Compare(b.PeakMS, a.PeakMS)
		}
		return cmp.Or(order, cmp.Compare(a.Fingerprint, b.Fingerprint))
	})
	out.Rows = out.Rows[:min(100, len(out.Rows))]
	return out, nil
}

func (s *performanceService) slowHistory(w http.ResponseWriter, r *http.Request) {
	src := s.h.get(r.PathValue("id"))
	if src == nil {
		fail(w, 404, errors.New("连接已断开"))
		return
	}
	teamTarget(r, grantKey(src)[:12])
	if src.Info.Kind != "mysql" && src.Info.Kind != "postgres" {
		fail(w, 400, errors.New("慢 SQL 指纹历史仅支持 MySQL 和 PostgreSQL"))
		return
	}
	f, err := slowOptions(r.URL.Query())
	if err != nil {
		fail(w, 400, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	key := historyKey(src)
	out, err := s.slowReport(ctx, key, time.Now(), f)
	if err != nil {
		switch {
		case errors.Is(err, slowTooMany):
			fail(w, 422, err)
		case ctx.Err() != nil:
			fail(w, 408, errors.New("查询超时或取消，请缩短查询时间范围"))
		default:
			fail(w, 500, historyFailure)
		}
		return
	}
	s.mu.Lock()
	out.Enabled = s.enabled[key]
	if run := s.runs[src.Info.ID]; run != nil && run.issue != "" {
		out.Warning += " " + run.issue
	}
	if s.retentionFailed {
		out.Warning += " 历史清理失败，可能保留了超过 30 天的数据，请检查本地状态目录"
	}
	s.mu.Unlock()
	if s.h.get(src.Info.ID) != src {
		fail(w, 409, errors.New("连接已断开"))
		return
	}
	if f.summary {
		respond(w, 200, slowSummary{
			Intervals: out.Intervals, Unkeyed: out.Unkeyed, Matched: out.Matched,
			WorstAvgMS: out.worstAvgMS, HasWarning: out.Warning != "",
		})
		return
	}
	respond(w, 200, out)
}
