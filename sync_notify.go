package main

import (
	"context"
	"slices"
	"time"
)

// Only the availability of the integration reaches the browser.
type dingTalkStatus struct {
	Configured bool   `json:"configured"`
	Error      string `json:"error,omitempty"`
}

// A scheduled run can fail before it obtains a connection or opens a transaction.
// Persist this condition once and pause, instead of raising an alert on every tick.
func (s *syncService) failSchedule(j *syncJob, message string) {
	now := time.Now()
	j.next = time.Time{}
	j.warning = message
	r := syncRecord{Started: now, Finished: now, Trigger: "scheduled", Status: "failed", Error: message}
	j.Runs = append([]syncRecord{r}, j.Runs[:min(len(j.Runs), 29)]...)
	s.recordOutcome(j, "调度中断")
}

// Caller holds s.mu. Store pending before delivery. On a restart a pending
// receipt is treated as unknown and is never replayed automatically.
func (s *syncService) recordOutcome(j *syncJob, category string) {
	r := &j.Runs[0]
	prepare := func() {
		if !j.NotifyFailure || category == "" {
			return
		}
		if s.notifier == nil {
			r.Notification = "unavailable"
			r.NotificationError = "钉钉机器人未配置或配置无效"
		} else {
			r.Notification = "pending"
		}
	}
	prepare()
	if s.save() != nil {
		j.next = time.Time{}
		j.warning = "任务记录未能落盘，调度已暂停，请核对目标库和本地存储"
		if category == "" && r.Status != "canceled" {
			category = "记录保存失败"
			prepare()
		}
		// The durable run is still running. Later notification saves must
		// not silently release its archives or write guard.
		if r.Attempts > 0 {
			r.Uncertain = true
			r.Status = "interrupted"
			r.Error = j.warning
		}
	}
	if r.Notification != "pending" {
		return
	}
	alert := syncAlert{JobID: j.ID, Category: category, Attempts: r.Attempts, At: r.Finished}
	started := r.Started
	notifier := s.notifier
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ctx, cancel := context.WithTimeout(s.ctx, 6*time.Second)
		defer cancel()
		err := notifier.Notify(ctx, alert)
		s.mu.Lock()
		defer s.mu.Unlock()
		// An edit or a new run may have replaced the original job or run slice.
		_, job := s.find(alert.JobID)
		if job == nil {
			return
		}
		i := slices.IndexFunc(job.Runs, func(v syncRecord) bool { return v.Started.Equal(started) })
		if i < 0 {
			return
		}
		record := &job.Runs[i]
		if err != nil {
			record.Notification = "failed"
			record.NotificationError = err.Error()
		} else {
			record.Notification = "sent"
		}
		if s.save() != nil {
			job.warning = "告警投递结果未能落盘，请检查本地存储"
		}
	}()
}
