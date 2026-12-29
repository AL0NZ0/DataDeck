package main

import (
	"errors"
	"slices"
	"time"
)

const (
	maxNoticeAttempts = 3
	maxNoticeAge      = 5 * time.Minute
	maxQueuedNotices  = 4 * maxAlertRules
)

// Count individual notices at their final disposition only. Retries and
// batching affect HTTP traffic, not the number of notifications delivered.
type deliveryTotals struct {
	Sent     uint64     `json:"sent"`
	Failed   uint64     `json:"failed"`
	Unknown  uint64     `json:"unknown"`
	LastSent *time.Time `json:"lastSent,omitempty"`
}

func (d *deliveryTotals) record(e alertEvent, now time.Time) {
	switch e.Delivery {
	case "sent":
		d.Sent++
		d.LastSent = &now
	case "failed":
		if e.Unknown {
			d.Unknown++
		} else {
			d.Failed++
		}
	}
}

type noticeQueueStats struct {
	deliveryTotals
	OldestSeconds int64  `json:"oldestSeconds"`
	Pending       int    `json:"pending"`
	Retrying      int    `json:"retrying"`
	InFlight      int    `json:"inFlight"`
	Capacity      int    `json:"capacity"`
	Rejected      uint64 `json:"rejected"`
}

// Caller holds s.mu. Pending includes jobs in the current request.
func (s *alertService) queueStats() noticeQueueStats {
	now := time.Now()
	out := noticeQueueStats{deliveryTotals: s.book.totals, Pending: len(s.book.queue), Capacity: maxQueuedNotices, Rejected: s.book.rejected}
	for _, e := range s.book.queue {
		if !e.At.IsZero() {
			out.OldestSeconds = max(out.OldestSeconds, int64(now.Sub(e.At)/time.Second))
		}
		if e.inFlight {
			out.InFlight++
		} else if e.RetryAt != nil {
			out.Retrying++
		}
	}
	return out
}

func (e *alertEvent) finishDelivery(state, reason string) {
	e.Delivery = state
	e.Error = reason
	e.RetryAt = nil
	e.owner = nil
}

// The worker runs alone, outside the sampler. A future retry must not block
// unrelated rules. Only a pending job in this process has an owner.
func (s *alertService) deliver() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.deliveries:
		case <-tick.C:
		}
		for s.ctx.Err() == nil {
			batch := s.nextDelivery(time.Now())
			if len(batch) == 0 {
				break
			}
			err := s.bot.send(s.ctx, batch.message())
			s.completeDelivery(batch, time.Now(), err)
		}
	}
}

func (e *alertEvent) muteDelivery() {
	run := e.owner
	// Release the first unsent notification on unmute. Cancelling a
	// reminder must preserve an earlier delivery and its recovery.
	if e.Action != "recovered" && run.Since != nil && run.Since.Equal(e.Since) &&
		run.lastNotice.Equal(e.At) && !run.delivered.Equal(e.Since) {
		run.lastNotice = time.Time{}
	}
	e.finishDelivery("muted", "")
}

// Stage the queue and the receipts with the rule. Even if unmuted before
// the next worker tick, the old notification must never be sent again.
func (b *alertBook) muteDeliveries(id string, run *alertRuntime) {
	b.queue = slices.Clone(b.queue)
	b.Events = slices.Clone(b.Events)
	for i := range b.queue {
		e := &b.queue[i]
		if e.RuleID != id || e.owner != run {
			continue
		}
		if e.inFlight {
			e.muteRetry = true
			continue
		}
		e.muteDelivery()
		b.updateReceipt(*e)
	}
	b.queue = slices.DeleteFunc(b.queue, func(e alertEvent) bool { return e.Delivery != "pending" })
}

// Check invalidation before the retry deadline. A delivery queued during a
// network failure can become stale well before the network recovers.
func (s *alertService) checkDelivery(e *alertEvent, now time.Time) {
	run := s.runs[e.RuleID]
	if run == nil || run != e.owner || s.bot == nil || s.h.get(run.Source) == nil {
		e.finishDelivery("interrupted", "规则或连接已变更")
		return
	}
	for _, rule := range s.book.Rules {
		if rule.ID == e.RuleID && rule.muted(now) {
			e.muteDelivery()
			return
		}
	}
	// Preserve immediate trigger/recovery ordering. Once delayed, only send
	// for the current incident and suppress any superseded recovery.
	delayed := e.RetryAt != nil || now.Sub(e.At) >= alertPeriod
	switch {
	case e.Action == "recovered" && !run.delivered.Equal(e.Since):
		e.finishDelivery("suppressed", "本次异常没有成功投递的通知")
	case e.Action == "recovered" && delayed && run.Fired != nil:
		e.finishDelivery("suppressed", "已有新的告警，已取消旧恢复通知")
	case e.Action != "recovered" && delayed && (run.Fired == nil || run.Since == nil || !run.Since.Equal(e.Since)):
		e.finishDelivery("suppressed", "本次异常已结束，已取消延迟通知")
	case now.Sub(e.At) >= maxNoticeAge:
		e.finishDelivery("failed", "通知已超过 5 分钟，已停止补发")
	}
}

func (s *alertService) nextDelivery(now time.Time) noticeBatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := false
	var batch noticeBatch
	for i := range s.book.queue {
		e := &s.book.queue[i]
		if e.inFlight || !batch.accepts(e) {
			continue
		}
		s.checkDelivery(e, now)
		if e.Delivery != "pending" {
			s.book.totals.record(*e, now)
			s.book.updateReceipt(*e)
			changed = true
			continue
		}
		if e.RetryAt != nil && now.Before(*e.RetryAt) {
			continue
		}
		e.inFlight = true
		batch = append(batch, *e)
		if len(batch) == maxNoticeBatch {
			break
		}
	}
	if changed {
		s.saveDeliveries()
	}
	return batch
}

// An old event may already have rolled out of the audit history. Its
// receipt must still update the incident and the next reminder deadline.
func (b *alertBook) updateReceipt(e alertEvent) {
	if history := b.findEvent(e.ID); history != nil {
		e.owner = nil
		*history = e
	}
}

func (s *alertService) saveDeliveries() {
	s.book.queue = slices.DeleteFunc(s.book.queue, func(e alertEvent) bool { return e.Delivery != "pending" })
	_ = s.save(s.book)
}

func (s *alertService) completeDelivery(batch noticeBatch, now time.Time, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, job := range batch {
		i := slices.IndexFunc(s.book.queue, func(e alertEvent) bool {
			return e.inFlight && e.ID == job.ID && e.owner == job.owner
		})
		if i < 0 {
			continue
		}
		e := &s.book.queue[i]
		e.inFlight = false
		before := e.Attempts
		e.recordDelivery(now, err)
		// Keep confirmed successes and terminal errors, including unknown
		// receipts. Only cancel a retry that would otherwise be enqueued.
		if e.muteRetry && e.Delivery == "pending" {
			e.muteDelivery()
		}
		if e.Attempts > before {
			e.BatchSize = len(batch)
		}
		s.book.totals.record(*e, now)
		s.book.updateReceipt(*e)
	}
	s.saveDeliveries()
}

func (e *alertEvent) recordDelivery(now time.Time, err error) {
	var failure *dingFailure
	errors.As(err, &failure)
	if failure == nil || !failure.local {
		e.Attempts++
	}
	if err == nil {
		if e.Action != "recovered" {
			run := e.owner
			run.delivered = e.Since
			if run.Since != nil && run.Since.Equal(e.Since) && run.lastNotice.Equal(e.At) {
				run.lastNotice = now
			}
		}
		e.finishDelivery("sent", "")
		return
	}
	if failure != nil {
		e.Unknown = failure.unknown
		if (failure.local || failure.temporary) && e.Attempts < maxNoticeAttempts {
			delay := failure.wait
			if !failure.local {
				delay = max(delay, []time.Duration{5 * time.Second, 20 * time.Second}[e.Attempts-1])
			}
			next := now.Add(delay)
			if next.Before(e.At.Add(maxNoticeAge)) {
				e.RetryAt = &next
				e.Error = failure.message
				return
			}
			e.finishDelivery("failed", failure.message+"，下一次尝试将超过 5 分钟有效期")
			return
		}
	}
	e.finishDelivery("failed", err.Error())
}
