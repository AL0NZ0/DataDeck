package main

import (
	"context"
	"errors"
	"math"
	"time"
)

type attemptFailure struct {
	Attempt int       `json:"attempt"`
	Error   string    `json:"error"`
	At      time.Time `json:"at"`
}

type syncMonitor struct {
	Stage         string     `json:"stage"`
	Attempt       int        `json:"attempt"`
	TableIndex    int        `json:"tableIndex"`
	Total         *int64     `json:"total,omitempty"`
	TableRows     int64      `json:"tableRows"`
	TableTotal    int64      `json:"tableTotal"`
	RowsPerSecond float64    `json:"rowsPerSecond"`
	ETASeconds    *int64     `json:"etaSeconds,omitempty"`
	ElapsedMs     int64      `json:"elapsedMs"`
	RetryAt       *time.Time `json:"retryAt,omitempty"`
	Error         string     `json:"error,omitempty"`
}

type rateSample struct {
	at   time.Time
	rows int64
}

type inFlight struct {
	cancel   context.CancelFunc
	progress copyProgress
	samples  []rateSample
	retryAt  time.Time
}

// Keep the first reading of each second. A stalled copy decays to zero,
// while the database still gets a progress update for each successful batch.
func (f *inFlight) update(p copyProgress, now time.Time) {
	f.progress = p
	if p.Stage != "copying" {
		return
	}
	if n := len(f.samples); n == 0 || now.Sub(f.samples[n-1].at) >= time.Second {
		f.samples = append(f.samples, rateSample{at: now, rows: p.Rows})
		if len(f.samples) > 11 {
			f.samples = f.samples[1:]
		}
	}
}

func (f *inFlight) snapshot(now time.Time, r syncRecord) *syncMonitor {
	p := f.progress
	m := &syncMonitor{
		Stage: p.Stage, Attempt: r.Attempts, TableIndex: p.Index, Total: p.Total,
		TableRows: p.TableRows, TableTotal: p.TableTotal, ElapsedMs: max(0, now.Sub(r.Started).Milliseconds()),
	}
	if p.Stage == "retrying" {
		at := f.retryAt
		m.RetryAt = &at
		if len(r.Failures) > 0 {
			m.Error = r.Failures[len(r.Failures)-1].Error
		}
		return m
	}
	for _, sample := range f.samples {
		age := now.Sub(sample.at)
		if age > 11*time.Second || age <= 0 {
			continue
		}
		m.RowsPerSecond = float64(p.Rows-sample.rows) / age.Seconds()
		if p.Stage == "copying" && p.Total != nil && p.Rows < *p.Total && m.RowsPerSecond > 0 {
			seconds := math.Ceil(float64(*p.Total-p.Rows) / m.RowsPerSecond)
			if seconds < math.MaxInt64 {
				eta := int64(seconds)
				m.ETASeconds = &eta
			}
		}
		break
	}
	return m
}

func (r *syncRecord) setDuration() {
	if elapsed := r.Finished.Sub(r.Started); elapsed > 0 {
		r.DurationMs = max(1, elapsed.Milliseconds())
		r.RowsPerSecond = float64(r.Rows) / elapsed.Seconds()
	}
}

func (spec *syncSpec) normalizeRetry() error {
	if spec.MaxRetries < 0 || spec.MaxRetries > 3 {
		return errors.New("自动重试次数需为 0 至 3 次")
	}
	if spec.RetryDelay == 0 {
		spec.RetryDelay = 10
	}
	if spec.RetryDelay < 5 || spec.RetryDelay > 300 {
		return errors.New("首次重试间隔需为 5 至 300 秒")
	}
	return nil
}

func (spec syncSpec) backoff(attempt int) time.Duration {
	return time.Duration(min(300, spec.RetryDelay<<(attempt-1))) * time.Second
}

// The same inFlight reservation covers all attempts, including time spent
// waiting. Each attempt re-checks the plan and re-opens both transactions.
func (s *syncService) executeSync(ctx context.Context, j *syncJob, a, b *source) {
	for {
		var details []tableRun
		var positions map[string]string
		plans, signature, err := planSync(ctx, a, b, j.syncSpec)
		if err == nil && signature != j.Signature {
			err = errors.New("库表结构已变化，请核对后新建任务")
		}
		if err == nil && j.Mode == "full" && s.h.backups != nil {
			tables := make([]selection, len(plans))
			for i, p := range plans {
				tables[i] = selection{Name: p.To.Name, Namespace: p.To.Namespace}
			}
			err = s.h.backups.protect(ctx, b, tables, func(id string) error { return s.bindSafety(j, id) })
		}
		preflight := err != nil
		if err == nil {
			details, positions, err = copyMonitored(ctx, a, b, plans, j.Positions, func(progress copyProgress) {
				s.mu.Lock()
				j.running.update(progress, time.Now())
				s.mu.Unlock()
			})
		}
		s.mu.Lock()
		r := &j.Runs[0]
		if ctx.Err() == nil && retryableSyncError(err) && r.Attempts <= j.MaxRetries {
			now := time.Now()
			r.Failures = append(r.Failures, attemptFailure{r.Attempts, err.Error(), now})
			j.running.progress = copyProgress{Stage: "retrying"}
			j.running.samples = nil
			j.running.retryAt = now.Add(j.backoff(r.Attempts))
			if s.save() == nil {
				wait := time.Until(j.running.retryAt)
				s.mu.Unlock()
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
				}
				s.mu.Lock()
				if ctx.Err() == nil {
					r.Attempts++
					j.running.progress = copyProgress{Stage: "preparing"}
					j.running.retryAt = time.Time{}
					if s.save() == nil {
						s.mu.Unlock()
						continue
					}
					r.Attempts--
					err = errStore
				}
			} else {
				err = errStore
			}
		}
		s.finishSync(ctx, j, details, positions, err, preflight)
		s.mu.Unlock()
		return
	}
}

// Caller holds s.mu. Only a confirmed commit may advance cursors. A cancel
// racing with a successful Commit must not mark committed data as rolled back.
func (s *syncService) finishSync(ctx context.Context, j *syncJob, details []tableRun, positions map[string]string, err error, preflight bool) {
	r := &j.Runs[0]
	r.Finished = time.Now()
	var category string
	if err == nil {
		r.Status = "success"
		r.Details = details
		for _, d := range details {
			r.Rows += d.Rows
		}
		j.Positions = positions
		if !j.next.IsZero() {
			j.next, _ = j.Schedule.next(r.Finished)
		}
	} else {
		r.Status = "failed"
		r.Error = err.Error()
		j.next = time.Time{}
		switch {
		case unknownSyncRollback(err):
			r.Uncertain = true
			category = "回滚状态未知"
		case unknownSyncCommit(err):
			r.Uncertain = true
			category = "提交状态未知"
		case errors.Is(ctx.Err(), context.Canceled):
			r.Status = "canceled"
			r.Error = "已停止，未提交的写入已请求回滚"
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			r.Error = "执行超过 30 分钟，已停止"
			category = "执行超时"
		case errors.Is(err, errStore):
			category = "记录保存失败"
		case retryableSyncError(err) && r.Attempts > 1:
			category = "临时故障重试耗尽"
		case preflight:
			category = "任务预检失败"
		default:
			category = "同步失败"
		}
	}
	r.setDuration()
	j.running = nil
	s.recordOutcome(j, category)
	if r.needsReview() {
		s.pauseConflicts()
	}
}
