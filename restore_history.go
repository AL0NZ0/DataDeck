package main

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

var errRestoreState = errors.New("恢复记录无法保存，请检查备份目录权限和可用空间")

// Only manual archive restores use this journal. Change rollbacks are tracked
// by their own order. Never put the endpoint, SQL, tokens or driver errors in
// the public view.
type restoreView struct {
	ID         string          `json:"id"`
	Version    string          `json:"version"`
	ArchiveID  string          `json:"archiveId"`
	SafetyID   string          `json:"safetyId,omitempty"`
	SourceName string          `json:"sourceName"`
	TargetName string          `json:"targetName"`
	Actor      string          `json:"actor"`
	Tables     []selection     `json:"tables"`
	Started    time.Time       `json:"started"`
	Finished   *time.Time      `json:"finished,omitempty"`
	Status     string          `json:"status"`
	Message    string          `json:"message,omitempty"`
	Review     *syncResolution `json:"review,omitempty"`
}

type restoreRecord struct {
	restoreView
	Endpoint string `json:"endpoint"`
}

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

func (r restoreRecord) pending() bool {
	return r.Status == "running" || (r.Status == "unknown" && r.Review == nil)
}

func (b *backupService) restorePending(dst *source, tables []selection) bool {
	if b == nil || dst == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range b.restores {
		if r.pending() && r.Endpoint == scheduleEndpoint(dst) && writeSetsOverlap(dst, r.Tables, tables) {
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

func (b *backupService) restoreViews() []restoreView {
	out := make([]restoreView, len(b.restores))
	for i, r := range b.restores {
		out[i] = r.restoreView
	}
	return out
}

func (r restoreRecord) valid() bool {
	if !archiveID.MatchString(r.ID) || !archiveID.MatchString(r.Version) || !archiveID.MatchString(r.ArchiveID) ||
		r.Endpoint == "" || r.SourceName == "" || r.TargetName == "" || r.Actor == "" || r.Started.IsZero() ||
		len(r.Tables) == 0 || (r.SafetyID != "" && !archiveID.MatchString(r.SafetyID)) {
		return false
	}
	for _, t := range r.Tables {
		if t.Name == "" || t.Cursor != "" {
			return false
		}
	}
	if v := r.Review; v != nil && (r.Status != "unknown" || v.Actor == "" || v.At.IsZero() || !validRestoreReview(v.Outcome, v.Note)) {
		return false
	}
	switch r.Status {
	case "running":
		return r.Finished == nil
	case "success", "failed", "unknown":
		return r.Finished != nil && !r.Finished.IsZero()
	}
	return false
}

func (r *restoreRecord) unknown(message string) {
	now := time.Now()
	r.Status, r.Version, r.Message, r.Finished = "unknown", rand.Text(), message, &now
}

func (b *backupService) loadRestores() error {
	raw, err := os.ReadFile(filepath.Join(b.dir, "restores.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	broken := errors.New("恢复历史损坏或不可读，未覆盖原文件")
	if err != nil || json.Unmarshal(raw, &b.restores) != nil || b.restores == nil {
		return broken
	}
	seen := make(map[string]bool)
	changed := false
	for i := range b.restores {
		r := &b.restores[i]
		if seen[r.ID] || !r.valid() {
			return broken
		}
		seen[r.ID] = true
		if r.Status == "running" {
			r.unknown("服务中断，未记录最终结果。请检查新建表、已有表及行数据。")
			changed = true
		}
	}
	if changed {
		return b.saveRestores(b.restores)
	}
	return nil
}

// Compact only completed records. A pending restore and its archives are
// retained until an administrator resolves this exact run.
func (b *backupService) saveRestores(records []restoreRecord) error {
	kept := make([]restoreRecord, 0, len(records))
	completed := 0
	for _, r := range records {
		if !r.pending() {
			completed++
			if completed > 100 {
				continue
			}
		}
		kept = append(kept, r)
	}
	if savePrivateJSON(filepath.Join(b.dir, "restores.json"), kept) != nil {
		return errRestoreState
	}
	b.restores = kept
	return nil
}

func (b *backupService) beginRestore(r restoreRecord) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.saveRestores(append([]restoreRecord{r}, b.restores...))
}

func (b *backupService) finishRestore(r restoreRecord, msg string, result error) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	r.Finished = &now
	i := slices.IndexFunc(b.restores, func(row restoreRecord) bool { return row.ID == r.ID })
	if i < 0 {
		// Archive checks, preview validation or protection failed before
		// permission to write. Record the failure without exposing the cause.
		r.Status, r.Message = "failed", "恢复前检查或保护备份未完成，未开始写入。"
		if err := b.saveRestores(append([]restoreRecord{r}, b.restores...)); err != nil {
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

type restoreReviewInput struct {
	Version string `json:"version"`
	Confirm string `json:"confirm"`
	Outcome string `json:"outcome"`
	Note    string `json:"note"`
}

func validRestoreReview(outcome, note string) bool {
	return validOutcome(outcome) && strings.TrimSpace(note) != "" && utf8.RuneCountInString(note) <= 200 && !strings.ContainsFunc(note, unicode.IsControl)
}

func (b *backupService) reviewRestoreHTTP(w http.ResponseWriter, req *http.Request) {
	u := teamIdentity(req)
	if u.Name == "" || u.Role != "admin" {
		fail(w, 403, teamDenied)
		return
	}
	var in restoreReviewInput
	if !decode(w, req, &in) {
		return
	}
	if !validRestoreReview(in.Outcome, in.Note) {
		fail(w, 400, errors.New("请选择结论并填写 1 至 200 字单行核实依据"))
		return
	}
	id := req.PathValue("id")
	if jobs := b.h.jobs; jobs != nil {
		jobs.mu.Lock()
		jobs.pauseConflicts()
		jobs.mu.Unlock()
	}
	b.mu.Lock()
	i := slices.IndexFunc(b.restores, func(r restoreRecord) bool {
		return r.ID == id && r.Status == "unknown" && r.Review == nil && r.Version == in.Version && r.TargetName == in.Confirm
	})
	if i < 0 {
		b.mu.Unlock()
		fail(w, 409, errors.New("恢复记录已变化或目标连接名不匹配，请刷新后重试"))
		return
	}
	next := slices.Clone(b.restores)
	next[i].Review = &syncResolution{Actor: u.Name, At: time.Now(), Outcome: in.Outcome, Note: strings.TrimSpace(in.Note)}
	next[i].Version = rand.Text()
	err := b.saveRestores(next)
	b.mu.Unlock()
	if err != nil {
		fail(w, 503, err)
		return
	}
	teamTarget(req, "restore review "+in.Outcome+" · "+id)
	respond(w, 200, true)
}
