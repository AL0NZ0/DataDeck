package main

import (
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Legacy records contain a display name that cannot safely be split on a
// dot. An empty scope conservatively covers the entire identified database.
func (r changeRecord) writeTargets() []selection {
	if r.Target.Name == "" {
		return nil
	}
	return []selection{r.Target}
}

// Caller may hold jobs.mu. Never acquire it from inside the order lock.
func (s *changeService) changePending(dst *source, tables []selection) bool {
	if dst == nil || s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.records {
		r := &s.records[i]
		if r.Status != "unknown" {
			continue
		}
		if r.TargetEndpoint == "" {
			// An older order only has a connection fingerprint. Recover the
			// endpoint from that exact connection, never from an alias alone.
			s.h.mu.RLock()
			for _, src := range s.h.sources {
				if historyKey(src) == r.Identity {
					r.TargetEndpoint = scheduleEndpoint(src)
					break
				}
			}
			s.h.mu.RUnlock()
		}
		if r.TargetEndpoint != "" {
			if r.TargetEndpoint != scheduleEndpoint(dst) {
				continue
			}
		} else if r.Kind != "" && r.Kind != dst.Info.Kind {
			// A missing offline fingerprint cannot rule out an alias of
			// the same engine. Require review rather than risk overwriting.
			continue
		}
		if writeSetsOverlap(dst, r.writeTargets(), tables) {
			return true
		}
	}
	return false
}

// If saving the final event fails, the durable intent still says running
// or restoring. Make the same uncertainty visible now as on restart.
func (s *changeService) finishOrder(r changeRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.save(r); err != nil {
		for i := range s.records {
			if s.records[i].ID == r.ID {
				s.records[i].mark("unknown", "系统", "工单终态未能保存，请核对目标数据和备份后登记结论")
				break
			}
		}
		return err
	}
	return nil
}

type changeReviewInput struct {
	At      time.Time `json:"at"`
	Confirm string    `json:"confirm"`
	Outcome string    `json:"outcome"`
	Note    string    `json:"note"`
}

func (s *changeService) reviewResultHTTP(w http.ResponseWriter, req *http.Request) {
	u := teamIdentity(req)
	if u.Name == "" || u.Role != "admin" {
		fail(w, 403, teamDenied)
		return
	}
	var in changeReviewInput
	if !decode(w, req, &in) {
		return
	}
	in.Note = strings.TrimSpace(in.Note)
	if in.At.IsZero() || !validOutcome(in.Outcome) || in.Note == "" || utf8.RuneCountInString(in.Note) > 200 || strings.ContainsFunc(in.Note, unicode.IsControl) {
		fail(w, 400, errors.New("请选择结论并填写 1 至 200 字单行核实依据"))
		return
	}
	id := req.PathValue("id")
	if jobs := s.h.jobs; jobs != nil {
		jobs.mu.Lock()
		jobs.pauseConflicts()
		jobs.mu.Unlock()
	}
	if err := s.reviewResult(id, u.Name, in); err != nil {
		status := 409
		if errors.Is(err, errChangeState) {
			status = 503
		}
		fail(w, status, err)
		return
	}
	teamTarget(req, "review "+in.Outcome+" · "+id)
	respond(w, 200, true)
}

// A reviewed order is terminal. Never grant a new execution or rollback.
func (s *changeService) reviewResult(id, actor string, in changeReviewInput) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.records {
		if r.ID != id {
			continue
		}
		if r.Status != "unknown" || len(r.Events) == 0 || !r.Events[len(r.Events)-1].At.Equal(in.At) || in.Confirm != r.Name {
			return errors.New("待核实工单已变化或目标连接名不匹配，请刷新后重试")
		}
		r.mark("reviewed", actor, in.Note)
		r.Events[len(r.Events)-1].Outcome = in.Outcome
		return s.save(r)
	}
	return errChangeStatus
}

// Called with backups.mu held. The reverse lock order is not allowed.
func (s *changeService) changePinned(id string) bool {
	if id == "" || s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.records {
		if (r.Backup == id || r.RollbackSafety == id) && (r.Status == "running" || r.Status == "restoring" || r.Status == "unknown") {
			return true
		}
	}
	return false
}
