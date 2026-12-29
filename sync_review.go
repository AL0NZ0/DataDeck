package main

import (
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

var errSyncReview = errors.New("上次同步结果待核实，请先核对目标数据并登记结论")

type syncResolution struct {
	Actor   string    `json:"actor"`
	At      time.Time `json:"at"`
	Outcome string    `json:"outcome"`
	Note    string    `json:"note"`
}

func validOutcome(outcome string) bool {
	return outcome == "consistent" || outcome == "rolled_back" || outcome == "reconciled"
}

func (r syncRecord) needsReview() bool {
	if v := r.Review; v != nil && !v.At.IsZero() && v.Actor != "" && validOutcome(v.Outcome) && v.Note != "" {
		return false
	}
	// Older files only have a status and the sanitized transaction error.
	return r.Uncertain || r.Status == "interrupted" || r.Status == "failed" && (r.Error == errUnknownSyncCommit.Error() || r.Error == errUnknownSyncRollback.Error())
}

func (j *syncJob) needsReview() bool {
	return len(j.Runs) > 0 && j.Runs[0].needsReview()
}

type syncReviewInput struct {
	Started time.Time `json:"started"`
	Confirm string    `json:"confirm"`
	Outcome string    `json:"outcome"`
	Note    string    `json:"note"`
}

func (s *syncService) reviewHTTP(w http.ResponseWriter, r *http.Request) {
	u := teamIdentity(r)
	if u.Name == "" || u.Role != "admin" {
		fail(w, 403, teamDenied)
		return
	}
	var in syncReviewInput
	if !decode(w, r, &in) {
		return
	}
	in.Note = strings.TrimSpace(in.Note)
	if in.Started.IsZero() || !validOutcome(in.Outcome) || in.Note == "" || utf8.RuneCountInString(in.Note) > 200 || strings.ContainsFunc(in.Note, unicode.IsControl) {
		fail(w, 400, errors.New("请选择结论并填写 1 至 200 字单行核实依据"))
		return
	}
	id := r.PathValue("id")
	s.mu.Lock()
	err := s.review(id, u.Name, in)
	s.mu.Unlock()
	if err != nil {
		status := 409
		if errors.Is(err, errStore) {
			status = 503
		}
		fail(w, status, err)
		return
	}
	teamTarget(r, "review "+in.Outcome+" · "+id)
	respond(w, 200, true)
}

// A review acknowledges one specific run. It never writes the target,
// guesses the cursor, schedules a run or grants permission for a retry.
func (s *syncService) review(id, actor string, in syncReviewInput) error {
	_, j := s.find(id)
	if j == nil || j.running != nil || !j.next.IsZero() || !j.needsReview() || !j.Runs[0].Started.Equal(in.Started) || in.Confirm != j.TargetName {
		return errors.New("待核实记录已变化或目标连接名不匹配，请刷新后重试")
	}
	s.pauseConflicts()
	r := &j.Runs[0]
	old := *r
	r.Uncertain = false
	r.Review = &syncResolution{Actor: actor, At: time.Now().UTC(), Outcome: in.Outcome, Note: in.Note}
	if s.save() != nil {
		*r = old
		return errStore
	}
	j.approval = approval{}
	return nil
}
