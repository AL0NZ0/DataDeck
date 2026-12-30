package main

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

var errWriteHistory = errors.New("写入记录无法保存，请检查本地目录权限和可用空间")

// The restore and schema/repair journals use separate files. Only the
// private record stores an endpoint. Never persist SQL, tokens or driver errors.
type writeView struct {
	ID         string          `json:"id"`
	Version    string          `json:"version"`
	Kind       string          `json:"kind,omitempty"`
	ArchiveID  string          `json:"archiveId,omitempty"`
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

type writeRecord struct {
	writeView
	Endpoint string `json:"endpoint"`
}

func (r writeRecord) pending() bool {
	return r.Status == "running" || (r.Status == "unknown" && r.Review == nil)
}

func writeViews(records []writeRecord) []writeView {
	out := make([]writeView, len(records))
	for i, r := range records {
		out[i] = r.writeView
	}
	return out
}

func (r writeRecord) valid(restore bool) bool {
	if restore {
		// Legacy restore journals have no kind, but always identify the archive.
		if r.Kind != "" || !archiveID.MatchString(r.ArchiveID) {
			return false
		}
	} else if r.ArchiveID != "" || (r.Kind != "create" && r.Kind != "schema" && r.Kind != "data") {
		return false
	}
	if !archiveID.MatchString(r.ID) || !archiveID.MatchString(r.Version) ||
		r.Endpoint == "" || r.SourceName == "" || r.TargetName == "" || r.Actor == "" || r.Started.IsZero() ||
		len(r.Tables) == 0 || (r.SafetyID != "" && !archiveID.MatchString(r.SafetyID)) {
		return false
	}
	for _, t := range r.Tables {
		if t.Name == "" || t.Cursor != "" {
			return false
		}
	}
	if v := r.Review; v != nil && (r.Status != "unknown" || v.Actor == "" || v.At.IsZero() || !validWriteReview(v.Outcome, v.Note)) {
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

func (r *writeRecord) unknown(message string) {
	now := time.Now()
	r.Status, r.Version, r.Message, r.Finished = "unknown", rand.Text(), message, &now
}

func loadWriteHistory(path string, restore bool) ([]writeRecord, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	broken := errors.New("写入历史损坏或不可读，未覆盖原文件")
	if restore {
		broken = errors.New("恢复历史损坏或不可读，未覆盖原文件")
	}
	var records []writeRecord
	if err != nil || json.Unmarshal(raw, &records) != nil || records == nil {
		return nil, broken
	}
	seen := make(map[string]bool)
	changed := false
	for i := range records {
		r := &records[i]
		if seen[r.ID] || !r.valid(restore) {
			return nil, broken
		}
		seen[r.ID] = true
		if r.Status == "running" {
			r.unknown("服务中断，未记录最终结果。请检查新建表、已有表及行数据。")
			changed = true
		}
	}
	if changed {
		return saveWriteHistory(path, records)
	}
	return records, nil
}

// Only compact completed runs. Pending runs and their archive links must
// survive until an administrator has resolved the exact run.
func saveWriteHistory(path string, records []writeRecord) ([]writeRecord, error) {
	kept := make([]writeRecord, 0, len(records))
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
	if savePrivateJSON(path, kept) != nil {
		return nil, errWriteHistory
	}
	return kept, nil
}

type writeReviewInput struct {
	Version string `json:"version"`
	Confirm string `json:"confirm"`
	Outcome string `json:"outcome"`
	Note    string `json:"note"`
}

func validWriteReview(outcome, note string) bool {
	return validOutcome(outcome) && strings.TrimSpace(note) != "" && utf8.RuneCountInString(note) <= 200 && !strings.ContainsFunc(note, unicode.IsControl)
}

// Return a copy. The caller publishes it only after saving it successfully.
func reviewWrite(records []writeRecord, id, actor string, in writeReviewInput) ([]writeRecord, error) {
	i := slices.IndexFunc(records, func(r writeRecord) bool {
		return r.ID == id && r.Status == "unknown" && r.Review == nil && r.Version == in.Version && r.TargetName == in.Confirm
	})
	if i < 0 || actor == "" || !validWriteReview(in.Outcome, in.Note) {
		return nil, errors.New("写入记录已变化或目标连接名不匹配，请刷新后重试")
	}
	// A long-pending record may sit behind 100 completed runs. Retain its
	// newly registered conclusion as the most recent completed operation.
	next := slices.Clone(records)
	copy(next[1:i+1], records[:i])
	next[0] = records[i]
	next[0].Review = &syncResolution{Actor: actor, At: time.Now(), Outcome: in.Outcome, Note: strings.TrimSpace(in.Note)}
	next[0].Version = rand.Text()
	return next, nil
}
