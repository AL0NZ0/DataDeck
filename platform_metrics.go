package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// Only retain a digest for comparison. Empty disables the endpoint.
func metricsKey(token string) (*[sha256.Size]byte, error) {
	if token == "" {
		return nil, nil
	}
	if len(token) < 32 || len(token) > 256 || !regexp.MustCompile(`^[a-zA-Z0-9._~+/-]{32,}={0,2}$`).MatchString(token) {
		return nil, errors.New("DATADECK_METRICS_TOKEN 应为 32 至 256 字符的独立 Bearer 令牌")
	}
	key := sha256.Sum256([]byte(token))
	return &key, nil
}

func (p *platformMonitor) metricsHTTP(w http.ResponseWriter, r *http.Request) {
	key := p.h.metricsKey
	if key == nil {
		http.NotFound(w, r)
		return
	}
	headers := r.Header.Values("Authorization")
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	supplied := sha256.Sum256([]byte(token))
	if r.URL.RawQuery != "" || len(headers) != 1 || !ok || !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare(key[:], supplied[:]) != 1 {
		w.Header().Set("WWW-Authenticate", `Bearer realm="datadeck-metrics"`)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	status := p.status()
	pools, available := p.pools.sample(p.h, time.Now())
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(platformMetrics(status, pools, available)))
}

func metricBool(v bool) int {
	if v {
		return 1
	}
	return 0
}

// Use only fixed metric and scheduler names. No database or task names,
// identifiers, errors, paths, or connection strings are concatenated here.
func platformMetrics(s platformStatus, pools poolReport, available bool) string {
	var b strings.Builder
	declare := func(name, kind, help string) {
		fmt.Fprintf(&b, "# HELP datadeck_%s %s\n# TYPE datadeck_%s %s\n", name, help, name, kind)
	}
	write := func(name, help string, value any) {
		kind := "gauge"
		if strings.HasSuffix(name, "_total") {
			kind = "counter"
		}
		declare(name, kind, help)
		fmt.Fprintf(&b, "datadeck_%s %v\n", name, value)
	}
	write("ready", "Local storage readiness.", metricBool(s.Ready))
	write("storage_checked_timestamp_seconds", "Last local readiness probe, in Unix seconds.", s.Checked.Unix())
	write("uptime_seconds", "Server uptime in seconds.", s.Uptime)
	write("issues", "Current platform warnings including readiness failures.", len(s.Issues))
	write("queries_active", "Active workbench queries.", s.Load.Queries)
	write("queries_limit", "Concurrent workbench query limit.", s.Load.QueryLimit)
	write("exports_active", "Active exports.", s.Load.Exports)
	write("exports_limit", "Concurrent export limit.", s.Load.ExportLimit)
	write("workload_rejected_total", "Query and export rejections since startup.", s.Load.Rejected)
	for _, family := range []struct {
		name, help string
		value      func(platformTask) int
	}{
		{"tasks_available", "Whether scheduler statistics are available.", func(t platformTask) int { return metricBool(!t.Unavailable) }},
		{"tasks_active", "Running tasks including manual work.", func(t platformTask) int { return t.Active }},
		{"tasks_enabled", "Enabled plans or rules.", func(t platformTask) int { return t.Enabled }},
	} {
		declare(family.name, "gauge", family.help)
		for _, t := range s.Tasks {
			if t.Unavailable && family.name != "tasks_available" {
				continue
			}
			fmt.Fprintf(&b, "datadeck_%s{kind=%q} %d\n", family.name, t.kind, family.value(t))
		}
	}
	if n, ok := s.writeCounts["sync"]; ok {
		write("sync_pending_reviews", "Sync tasks awaiting review.", n)
	}
	if len(s.writeCounts) > 0 {
		declare("pending_writes", "gauge", "Writes with uncertain outcomes awaiting manual review.")
		for _, kind := range []string{"sync", "create", "schema", "data", "restore", "change"} {
			if n, ok := s.writeCounts[kind]; ok {
				fmt.Fprintf(&b, "datadeck_pending_writes{kind=%q} %d\n", kind, n)
			}
		}
	}
	if q := s.Queue; q != nil {
		write("alert_queue_pending", "Pending alert notices including in-flight requests.", q.Pending)
		write("alert_queue_capacity", "Alert queue capacity in notices.", q.Capacity)
		write("alert_queue_inflight", "Alert notices in flight.", q.InFlight)
		write("alert_queue_retrying", "Alert notices awaiting retry.", q.Retrying)
		write("alert_queue_rejected_total", "Alert notices rejected at capacity since startup.", q.Rejected)
		write("alert_delivery_sent_total", "Alert notices confirmed delivered since startup.", q.Sent)
		write("alert_delivery_failed_total", "Definitively failed notices, including rejections, since startup.", q.Failed)
		write("alert_delivery_unknown_total", "Alert notices with ambiguous receipts since startup.", q.Unknown)
		write("alert_queue_oldest_seconds", "Age of oldest outstanding notice in seconds, zero when empty.", q.OldestSeconds)
		if q.LastSent != nil {
			write("alert_delivery_last_success_timestamp_seconds", "Latest confirmed alert delivery since startup, in Unix seconds.", q.LastSent.Unix())
		}
	}
	write("pools_available", "Whether client pool statistics are available.", metricBool(available))
	if available {
		var supported, unsupported, open, idle, used, pressure, sustained, capacity int
		var waits, closed int64
		var waitMS float64
		for _, v := range pools.Pools {
			if !v.Supported {
				unsupported++
				continue
			}
			supported++
			open += v.Open
			idle += v.Idle
			used += v.InUse
			capacity += v.Limit
			pressure += metricBool(v.Pressure)
			sustained += metricBool(v.Sustained)
			waits += v.WaitCount
			waitMS += v.WaitMS
			closed += v.Closed
		}
		write("pools_supported", "Client pools reporting statistics.", supported)
		write("pools_unsupported", "Sources without client pool statistics.", unsupported)
		write("pools_open", "Open client pool connections.", open)
		write("pools_idle", "Idle client pool connections.", idle)
		write("pools_in_use", "In-use client pool connections.", used)
		write("pools_finite_capacity", "Combined hard limits for bounded client pools only.", capacity)
		write("pools_pressure", "Pools at or above 80 percent utilization.", pressure)
		write("pools_sustained_pressure", "Pools with repeated high readings for at least 60 seconds.", sustained)
		// Gauges: disconnecting a source drops its contributions.
		write("pools_waits", "Accumulated waits across currently connected pools.", waits)
		write("pools_wait_seconds", "Accumulated wait time across currently connected pools.", waitMS/1000)
		write("pools_recycled", "Accumulated retirements across currently connected pools.", closed)
	}
	return b.String()
}
