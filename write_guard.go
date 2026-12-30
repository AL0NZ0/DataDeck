package main

import (
	"errors"
	"maps"
	"strings"
)

var errPendingDirect = errors.New("目标表有建表或修复进行中或待核实，请在数据同步中查看建表与修复记录")
var errPendingRestore = errors.New("目标表有恢复任务进行中或待核实，请检查备份恢复记录")
var errPendingChange = errors.New("目标表有工单结果待核实，请先在变更工单中登记结论")
var errPendingSync = errors.New("目标表有同步结果待核实，请先在数据同步中登记结论")

// Compare destination names, not source schema or cursor. Empty scopes are
// whole-database reservations (including incomplete legacy records).
func writeSetsOverlap(dst *source, left, right []selection) bool {
	if len(left) == 0 || len(right) == 0 {
		return true
	}
	key := func(t selection) string {
		name := t.Name
		switch dst.Info.Kind {
		case "mysql", "sqlite", "demo":
			name = strings.ToLower(name)
		}
		return tableKey(targetNamespace(t.Namespace, dst), name)
	}
	keys := make(map[string]struct{}, len(left))
	for _, t := range left {
		if t.Name == "" {
			return true
		}
		keys[key(t)] = struct{}{}
	}
	for _, t := range right {
		if _, ok := keys[key(t)]; ok || t.Name == "" {
			return true
		}
	}
	return false
}

// The endpoint digest deliberately ignores credentials. For jobs predating
// that field, prefer the original connection fingerprint. If it cannot be
// resolved, do not assume a different login necessarily means a different DB.
func (s *syncService) sameWriteTarget(j *syncJob, dst *source) bool {
	if j.TargetEndpoint != "" {
		return j.TargetEndpoint == scheduleEndpoint(dst)
	}
	if j.TargetIdentity != "" && j.TargetIdentity == dst.identity {
		return true
	}
	if _, old := s.resolve(j); old != nil {
		return scheduleEndpoint(old) == scheduleEndpoint(dst)
	}
	if j.Target == "sync_demo" || dst.Info.ID == "sync_demo" {
		return j.Target == dst.Info.ID
	}
	return true
}

// Hold jobs.mu throughout the check and reservation. Never take jobs.mu
// from inside a backup or change lock (see profileImpact lock order).
func (s *syncService) pendingWrite(dst *source, tables []selection) error {
	return s.writeConflict(dst, tables, false)
}

func (s *syncService) writeConflict(dst *source, tables []selection, reviewOnly bool) error {
	for _, j := range s.jobs {
		if j.needsReview() && s.sameWriteTarget(j, dst) && writeSetsOverlap(dst, j.Tables, tables) {
			return errPendingSync
		}
	}
	for _, r := range s.writes {
		if (!reviewOnly || r.Status == "unknown") && r.pending() && r.Endpoint == scheduleEndpoint(dst) && writeSetsOverlap(dst, r.Tables, tables) {
			return errPendingDirect
		}
	}
	if s.h.backups.restoreConflict(dst, tables, reviewOnly) {
		return errPendingRestore
	}
	if s.h.changes.changePending(dst, tables) {
		return errPendingChange
	}
	return nil
}

func (s *syncService) guardWrite(dst *source, tables []selection) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingWrite(dst, tables)
}

// Invalidate previously granted sync permissions as soon as a writer
// publishes an uncertain outcome. Review itself must never re-arm a job.
func (s *syncService) pauseConflicts() {
	if c := s.h.changes; c != nil {
		c.revokeConflicts(s)
	}
	for _, j := range s.jobs {
		if j.running != nil || (j.next.IsZero() && j.approval.token == "") {
			continue
		}
		_, dst := s.resolve(j)
		if dst == nil {
			continue
		}
		if err := s.pendingWrite(dst, j.Tables); err != nil {
			j.approval = approval{}
			if !j.next.IsZero() {
				s.failSchedule(j, err.Error()+"，调度已暂停")
			}
		}
	}
	for token, t := range s.changeTickets {
		if dst := s.h.get(t.request.Target); dst != nil && s.pendingWrite(dst, t.request.Tables) != nil {
			delete(s.changeTickets, token)
		}
	}
	if b := s.h.backups; b != nil {
		// Copy tickets before checking the journal. pendingWrite takes
		// backups.mu itself. Whole-archive requests have an empty scope.
		b.mu.Lock()
		tickets := maps.Clone(b.tickets)
		b.mu.Unlock()
		for token, t := range tickets {
			dst := s.h.get(t.req.Target)
			if dst == nil || s.pendingWrite(dst, t.req.Tables) != nil {
				b.mu.Lock()
				delete(b.tickets, token)
				b.mu.Unlock()
			}
		}
	}
}

// Share the target reservation with sync, schema creation and comparison repair.
func (s *syncService) reserveWrite(dst *source, tables ...selection) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reserveWriteLocked(dst, tables...)
}

// Call with jobs.mu held so a restore cannot take a preview ticket before
// review, wait for the guard to clear, and then use the old ticket.
func (s *syncService) reserveWriteLocked(dst *source, tables ...selection) error {
	if dst.Info.Environment == "prod" {
		return readOnlyChange
	}
	if s.ctx.Err() != nil || s.h.get(dst.Info.ID) != dst {
		return errors.New("目标连接已变化")
	}
	if s.creating != nil || s.targetBusy(dst) {
		return errBusy
	}
	if err := s.pendingWrite(dst, tables); err != nil {
		return err
	}
	s.creating = &ddlRequest{Target: dst.Info.ID}
	s.wg.Add(1)
	return nil
}

// Serialize invalidation with ticket issuance, consumption and publication of
// the review. The callback may take the archive or order lock, in that order.
func (s *syncService) reviewConflicts(save func() error) error {
	if s != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.pauseConflicts()
	}
	return save()
}
