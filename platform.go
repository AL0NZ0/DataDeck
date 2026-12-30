package main

import (
	"context"
	"database/sql"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// POSIX access(2) masks. A read-only probe must not write test files.
const (
	directoryWriteSearch = 3 // W_OK | X_OK
	databaseReadWrite    = 6 // R_OK | W_OK
)

type platformMonitor struct {
	pools                 poolSampler
	h                     *hub
	started               time.Time
	mu                    sync.Mutex
	checked               time.Time
	failures              []string
	teamFile, historyFile os.FileInfo
}

type platformLoad struct {
	Queries     int32  `json:"queries"`
	QueryLimit  int    `json:"queryLimit"`
	Exports     int32  `json:"exports"`
	ExportLimit int    `json:"exportLimit"`
	Rejected    uint64 `json:"rejected"`
}

type platformStatus struct {
	writeCounts map[string]int
	Load        platformLoad      `json:"load"`
	Ready       bool              `json:"ready"`
	Uptime      int64             `json:"uptimeSeconds"`
	Checked     time.Time         `json:"checked"`
	Issues      []string          `json:"issues"`
	Tasks       []platformTask    `json:"tasks"`
	Queue       *noticeQueueStats `json:"queue,omitempty"`
	Pending     *int              `json:"pending"`
	Retrying    *int              `json:"retrying"`
}

type platformTask struct {
	kind        string
	Name        string `json:"name"`
	Active      int    `json:"active"`
	Enabled     int    `json:"enabled"`
	Unavailable bool   `json:"unavailable,omitempty"`
}

func (p *platformMonitor) routes(mux *http.ServeMux) {
	// A renamed or replaced database can leave the original SQLite descriptor
	// readable. Bind each probe to the files present when the service started.
	if p.h.jobs != nil && p.h.jobs.path != "" {
		p.teamFile, _ = os.Lstat(p.h.jobs.path + ".team.sqlite")
		p.historyFile, _ = os.Lstat(p.h.jobs.path + ".performance.sqlite")
	}
	mux.HandleFunc("GET /metrics", p.metricsHTTP)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		_, issues := p.storage()
		if len(issues) > 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/platform/pools", p.poolsHTTP)
	mux.HandleFunc("GET /api/platform/status", func(w http.ResponseWriter, r *http.Request) {
		if u := teamIdentity(r); u.Name == "" || u.Role != "admin" {
			fail(w, 403, teamDenied)
			return
		}
		respond(w, 200, p.status())
	})
}

// Keep public probes cheap even under concurrent polling. Probe only the two
// local SQLite stores, never a saved connection, webhook or object store.
// A caller disconnect cannot poison the shared result for other observers.
func (p *platformMonitor) storage() (time.Time, []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if time.Since(p.checked) < 2*time.Second {
		return p.checked, p.failures
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	failures := []string{}
	h := p.h
	base := ""
	if h.jobs != nil {
		base = h.jobs.path
	}
	if base == "" {
		failures = append(failures, "状态目录未初始化")
	} else if st, err := os.Stat(filepath.Dir(base)); err != nil || !st.IsDir() || st.Mode().Perm()&0222 == 0 || syscall.Access(filepath.Dir(base), directoryWriteSearch) != nil {
		failures = append(failures, "状态目录不可用或缺少写权限")
	}
	if h.team == nil || !platformDB(ctx, h.team.db, p.teamFile, base+".team.sqlite", "SELECT 1 FROM members LIMIT 1") {
		failures = append(failures, "账号库检查失败")
	}
	if h.performance == nil || !platformDB(ctx, h.performance.db, p.historyFile, base+".performance.sqlite", "SELECT count(*) FROM recording") {
		failures = append(failures, "性能历史库检查失败")
	}
	p.checked, p.failures = time.Now(), failures
	return p.checked, failures
}

func platformDB(ctx context.Context, db *sql.DB, original os.FileInfo, path, probe string) bool {
	st, err := os.Lstat(path)
	if err != nil || db == nil || original == nil || !os.SameFile(original, st) || !st.Mode().IsRegular() || st.Mode().Perm()&0777 != 0600 || st.Size() == 0 || syscall.Access(path, databaseReadWrite) != nil {
		return false
	}
	var n int
	return db.QueryRowContext(ctx, probe).Scan(&n) == nil
}

// Never wait on a scheduler lock (it may be flushing state). Show an
// unavailable reading separately from a measured zero. No raw errors,
// connection identifiers, queries, rule labels or paths leave this endpoint.
func (p *platformMonitor) status() platformStatus {
	at, failures := p.storage()
	out := platformStatus{Ready: len(failures) == 0, Checked: at, Uptime: int64(time.Since(p.started).Seconds()), Issues: append([]string{}, failures...)}
	// Missing keys indicate unavailable scheduler snapshots, not zero pending writes.
	out.writeCounts = make(map[string]int, 6)
	issue := func(msg string) { out.Issues = append(out.Issues, msg) }
	collect := func(kind, name string, mu *sync.Mutex, read func(*platformTask)) {
		t := platformTask{kind: kind, Name: name}
		if mu.TryLock() {
			defer mu.Unlock()
			read(&t)
		} else {
			t.Unavailable = true
		}
		out.Tasks = append(out.Tasks, t)
	}
	h := p.h
	out.Load = platformLoad{
		Queries: h.workload.queries.Load(), QueryLimit: maxActiveQueries,
		Exports: h.workload.exports.Load(), ExportLimit: maxActiveExports,
		Rejected: h.workload.rejected.Load(),
	}
	if s := h.jobs; s != nil {
		collect("sync", "数据同步", &s.mu, func(t *platformTask) {
			warning := false
			counts := out.writeCounts
			counts["sync"], counts["create"], counts["schema"], counts["data"] = 0, 0, 0, 0
			for _, r := range s.writes {
				if r.Status == "unknown" && r.Review == nil {
					switch r.Kind {
					case "create", "schema", "data":
						counts[r.Kind]++
					}
				}
			}
			for _, j := range s.jobs {
				if j.needsReview() {
					counts["sync"]++
				}
				if j.running != nil {
					t.Active++
				}
				if !j.next.IsZero() {
					t.Enabled++
				}
				warning = warning || j.warning != ""
			}
			if warning {
				issue("同步任务有运行或保存提示")
			}
		})
	}
	if s := h.backups; s != nil {
		collect("backup", "备份与恢复", &s.mu, func(t *platformTask) {
			out.writeCounts["restore"] = 0
			for _, r := range s.restores {
				if r.Status == "unknown" && r.Review == nil {
					out.writeCounts["restore"]++
				}
			}
			if s.active != nil {
				t.Active = 1
			}
			for _, plan := range s.Plans {
				if plan.Enabled {
					t.Enabled++
				}
			}
			if s.storeIssue != "" {
				issue("备份对象存储配置异常")
			}
		})
	}
	if s := h.automation; s != nil {
		collect("automation", "自动化", &s.mu, func(t *platformTask) {
			t.Active = s.active
			for _, j := range s.jobs {
				if j.enabled {
					t.Enabled++
				}
			}
			if s.warning != "" {
				issue("自动化记录保存异常")
			}
		})
	}
	if s := h.changes; s != nil {
		collect("change", "变更工单", &s.mu, func(t *platformTask) {
			out.writeCounts["change"] = 0
			for _, r := range s.records {
				switch r.Status {
				case "unknown":
					out.writeCounts["change"]++
				case "scheduled":
					t.Enabled++
				case "running", "restoring":
					t.Active++
				}
			}
		})
	}
	if s := h.inspection; s != nil {
		collect("inspection", "巡检", &s.mu, func(t *platformTask) {
			warn := false
			for _, v := range s.states {
				if v.Running {
					t.Active++
				}
				if v.Enabled {
					t.Enabled++
				}
				warn = warn || v.readError || v.Warning != ""
			}
			if warn {
				issue("巡检记录有异常提示")
			}
		})
	}
	if s := h.alerts; s != nil {
		collect("alert", "告警采样", &s.mu, func(t *platformTask) {
			t.Active = len(s.busy)
			t.Enabled = len(s.runs)
			stats := s.queueStats()
			out.Queue = &stats
			// Keep the existing top-level counters for older clients.
			out.Pending, out.Retrying = &stats.Pending, &stats.Retrying
			if stats.Pending == stats.Capacity {
				issue("告警通知队列已满")
			} else if stats.OldestSeconds >= 120 {
				issue("告警通知已等待至少 2 分钟，请检查投递通道")
			}
			if s.issue != "" {
				issue("告警记录保存异常")
			}
		})
	}
	if s := h.performance; s != nil {
		collect("performance", "性能采样", &s.mu, func(t *platformTask) {
			warn := s.retentionFailed
			for _, active := range s.enabled {
				if active {
					t.Enabled++
				}
			}
			for _, run := range s.runs {
				if run.busy {
					t.Active++
				}
				warn = warn || run.issue != ""
			}
			if warn {
				issue("性能历史写入或清理异常")
			}
		})
	}
	return out
}
