package main

import (
	"context"
	"strings"
)

func sampleDoris(ctx context.Context, src *source, r *liveSnapshot) {
	collectDorisSample(ctx, src.db, r.mode == sampleInteractive).live(r)
}

func (s dorisSample) live(r *liveSnapshot) {
	if s.connections == nil {
		r.Issues["metrics"] = dorisProcessIssue
		if r.mode == sampleInteractive {
			r.Issues["sessions"] = dorisProcessIssue
		}
		return
	}
	r.Values["connections"] = float64(*s.connections)
	if s.capacity > 0 {
		r.Values["maxConnections"] = float64(s.capacity)
	}
	switch {
	case s.active == nil:
		r.Issues["metrics"] = dorisCommandIssue
	case s.slow == nil:
		r.Values["active"] = float64(*s.active)
		r.Issues["metrics"] = dorisDurationIssue
	default:
		r.Values["active"] = float64(*s.active)
		r.Values["slowActive"] = float64(*s.slow)
	}
	if r.mode != sampleInteractive {
		return
	}
	r.Sessions = append(r.Sessions, s.sessions...)
	var issues []string
	if s.skipped {
		issues = append(issues, "已忽略持续时间无效的会话")
	}
	if s.truncated {
		issues = append(issues, "仅展示持续时间最长的 100 个连接")
	}
	if len(issues) != 0 {
		r.Issues["sessions"] = strings.Join(issues, "；")
	}
}
