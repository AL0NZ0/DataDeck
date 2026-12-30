package main

import (
	"errors"
	"net/http"
	"path/filepath"
	"slices"
	"time"
)

var errRestoreState = errors.New("恢复记录无法保存，请检查备份目录权限和可用空间")

func restoreSelections(e backupEntry, req restoreRequest) []selection {
	if len(req.Tables) != 0 {
		return slices.Clone(req.Tables)
	}
	out := make([]selection, 0, len(e.Tables))
	for _, t := range e.Tables {
		out = append(out, selection{Name: t.Name, Namespace: t.Namespace})
	}
	return out
}

func (b *backupService) restorePending(dst *source, tables []selection) bool {
	return b.restoreConflict(dst, tables, false)
}

func (b *backupService) restoreConflict(dst *source, tables []selection, reviewOnly bool) bool {
	if b == nil || dst == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range b.restores {
		if (!reviewOnly || r.Status == "unknown") && r.pending() && r.Endpoint == scheduleEndpoint(dst) && writeSetsOverlap(dst, r.Tables, tables) {
			return true
		}
	}
	return false
}

// Call under b.mu, including during scheduled retention.
func (b *backupService) restorePinned(id string) bool {
	for _, r := range b.restores {
		if r.pending() && (id == r.ArchiveID || id == r.SafetyID) {
			return true
		}
	}
	return false
}

func (b *backupService) restoreViews() []writeView {
	return writeViews(b.restores)
}

func (b *backupService) loadRestores() error {
	records, err := loadWriteHistory(filepath.Join(b.dir, "restores.json"), true)
	if errors.Is(err, errWriteHistory) {
		return errRestoreState
	}
	if err != nil {
		return err
	}
	b.restores = records
	return nil
}

func (b *backupService) saveRestores(records []writeRecord) error {
	kept, err := saveWriteHistory(filepath.Join(b.dir, "restores.json"), records)
	if err != nil {
		return errRestoreState
	}
	b.restores = kept
	return nil
}

func (b *backupService) beginRestore(r writeRecord) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.saveRestores(append([]writeRecord{r}, b.restores...))
}

func (b *backupService) finishRestore(r writeRecord, msg string, result error) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	r.Finished = &now
	i := slices.IndexFunc(b.restores, func(row writeRecord) bool { return row.ID == r.ID })
	if i < 0 {
		// Archive checks, preview validation or protection failed before
		// permission to write. Record the failure without exposing the cause.
		r.Status, r.Message = "failed", "恢复前检查或保护备份未完成，未开始写入。"
		if err := b.saveRestores(append([]writeRecord{r}, b.restores...)); err != nil {
			return "", err
		}
		return msg, result
	}
	switch {
	case result == nil:
		r.Status, r.Message = "success", msg
	case errors.Is(result, errRestoreUnknown):
		r.unknown("未能确认恢复结果。请检查建表情况、表结构和行数据。")
	default:
		r.Status, r.Message = "failed", "恢复事务未开始或已回滚。"
	}
	next := slices.Clone(b.restores)
	next[i] = r
	if b.saveRestores(next) != nil {
		// The durable record remains running. Keep the write guard in
		// memory too, even when a successful commit was observed.
		b.restores[i].unknown("最终结果未能保存。请先检查存储，再核实目标数据。")
		return "", errors.Join(errRestoreUnknown, errRestoreState)
	}
	return msg, result
}

func (b *backupService) reviewRestoreHTTP(w http.ResponseWriter, req *http.Request) {
	u := teamIdentity(req)
	if u.Name == "" || u.Role != "admin" {
		fail(w, 403, teamDenied)
		return
	}
	var in writeReviewInput
	if !decode(w, req, &in) {
		return
	}
	if !validWriteReview(in.Outcome, in.Note) {
		fail(w, 400, errors.New("请选择结论并填写 1 至 200 字单行核实依据"))
		return
	}
	id := req.PathValue("id")
	err := b.h.jobs.reviewConflicts(func() error {
		b.mu.Lock()
		defer b.mu.Unlock()
		next, err := reviewWrite(b.restores, id, u.Name, in)
		if err != nil {
			return errors.New("恢复记录已变化或目标连接名不匹配，请刷新后重试")
		}
		return b.saveRestores(next)
	})
	if err != nil {
		status := 409
		if errors.Is(err, errRestoreState) {
			status = 503
		}
		fail(w, status, err)
		return
	}
	teamTarget(req, "restore review "+in.Outcome+" · "+id)
	respond(w, 200, true)
}
