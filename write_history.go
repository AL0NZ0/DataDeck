package main

import (
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/AL0NZ0/DataDeck/internal/statecheck"
)

var errWriteHistory = errors.New("写入记录无法保存，请检查本地目录权限和可用空间")

type writeView = statecheck.WriteView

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
	return statecheck.Record{WriteView: r.writeView, Endpoint: r.Endpoint}.Valid(restore)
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
	loaded, ok := statecheck.DecodeJournal(raw, restore)
	if err != nil || !ok {
		return nil, broken
	}
	records := make([]writeRecord, len(loaded))
	changed := false
	for i, row := range loaded {
		records[i] = writeRecord{writeView: row.WriteView, Endpoint: row.Endpoint}
		r := &records[i]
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
	return statecheck.ValidReview(outcome, note)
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
