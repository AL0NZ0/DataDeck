// Package statecheck validates persisted state without starting services,
// mutating journal entries or contacting external systems.
package statecheck

import (
	"encoding/json"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

type Selection struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Cursor    string `json:"cursor,omitempty"`
}

type Resolution struct {
	Actor   string    `json:"actor"`
	At      time.Time `json:"at"`
	Outcome string    `json:"outcome"`
	Note    string    `json:"note"`
}

func ValidOutcome(outcome string) bool {
	return outcome == "consistent" || outcome == "rolled_back" || outcome == "reconciled"
}

// The restore and schema/repair journals use separate files. Only the
// private record stores an endpoint. Never persist SQL, tokens or driver errors.
type WriteView struct {
	ID         string      `json:"id"`
	Version    string      `json:"version"`
	Kind       string      `json:"kind,omitempty"`
	ArchiveID  string      `json:"archiveId,omitempty"`
	SafetyID   string      `json:"safetyId,omitempty"`
	SourceName string      `json:"sourceName"`
	TargetName string      `json:"targetName"`
	Actor      string      `json:"actor"`
	Tables     []Selection `json:"tables"`
	Started    time.Time   `json:"started"`
	Finished   *time.Time  `json:"finished,omitempty"`
	Status     string      `json:"status"`
	Message    string      `json:"message,omitempty"`
	Review     *Resolution `json:"review,omitempty"`
}

type Record struct {
	WriteView
	Endpoint string `json:"endpoint"`
}

func (r Record) Valid(restore bool) bool {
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
	if v := r.Review; v != nil && (r.Status != "unknown" || v.Actor == "" || v.At.IsZero() || !ValidReview(v.Outcome, v.Note)) {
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

func ValidReview(outcome, note string) bool {
	return ValidOutcome(outcome) && strings.TrimSpace(note) != "" && utf8.RuneCountInString(note) <= 200 && !strings.ContainsFunc(note, unicode.IsControl)
}

// DecodeJournal accepts both completed and interrupted operations. Only
// service startup may convert running records to unknown and save them.
func DecodeJournal(raw []byte, restore bool) ([]Record, bool) {
	var records []Record
	if json.Unmarshal(raw, &records) != nil || records == nil {
		return nil, false
	}
	seen := make(map[string]bool, len(records))
	for _, r := range records {
		if seen[r.ID] || !r.Valid(restore) {
			return nil, false
		}
		seen[r.ID] = true
	}
	return records, true
}
