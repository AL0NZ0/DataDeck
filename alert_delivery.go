package main

import (
	"errors"
	"time"
)

const (
	maxNoticeAttempts = 3
	maxNoticeAge      = 5 * time.Minute
)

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
			e.finishDelivery("muted", "")
			// Release the first unsent notification on unmute. Cancelling a
			// reminder must preserve an earlier delivery and its recovery.
			if e.Action != "recovered" && run.Since != nil && run.Since.Equal(e.Since) &&
				run.lastNotice.Equal(e.At) && !run.delivered.Equal(e.Since) {
				run.lastNotice = time.Time{}
			}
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
	for i := len(s.book.Events) - 1; i >= 0; i-- {
		e := &s.book.Events[i]
		if e.Delivery != "pending" || !batch.accepts(e) {
			continue
		}
		s.checkDelivery(e, now)
		if e.Delivery != "pending" {
			changed = true
			continue
		}
		if e.RetryAt != nil && now.Before(*e.RetryAt) {
			continue
		}
		batch = append(batch, *e)
		if len(batch) == maxNoticeBatch {
			break
		}
	}
	if changed {
		_ = s.save(s.book)
	}
	return batch
}

func (s *alertService) completeDelivery(batch noticeBatch, now time.Time, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, job := range batch {
		e := s.findEvent(job.ID)
		if e == nil || e.Delivery != "pending" || e.owner != job.owner {
			continue
		}
		before := e.Attempts
		e.recordDelivery(now, err)
		if e.Attempts > before {
			e.BatchSize = len(batch)
		}
	}
	_ = s.save(s.book)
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
