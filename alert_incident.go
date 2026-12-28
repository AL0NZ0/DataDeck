package main

import (
	"errors"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const maxIncidentActions = 20

type incidentAction struct {
	Actor  string    `json:"actor"`
	At     time.Time `json:"at"`
	Status string    `json:"status"`
	Note   string    `json:"note,omitempty"`
}

type incidentHistory struct {
	Version uint64           `json:"version"`
	Actions []incidentAction `json:"actions"`
}

func validIncidentAction(status, note string) bool {
	return (status == "acknowledged" || status == "working" || status == "resolved") && utf8.RuneCountInString(note) <= 300 &&
		!strings.ContainsFunc(note, func(r rune) bool { return unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t' })
}

func (b alertBook) validHandling() bool {
	if len(b.Handling) > maxAlertEvents+maxAlertRules {
		return false
	}
	for _, h := range b.Handling {
		if len(h.Actions) == 0 || len(h.Actions) > maxIncidentActions || h.Version < uint64(len(h.Actions)) {
			return false
		}
		for _, a := range h.Actions {
			if !teamName.MatchString(a.Actor) || a.At.IsZero() || !validIncidentAction(a.Status, a.Note) {
				return false
			}
		}
	}
	return true
}

// All events in one continuous breach share Since. A new breach of the
// same rule has independent status, even if the previous one is unresolved.
func incidentID(rule string, since time.Time) string {
	return rule + "-" + strconv.FormatInt(since.UnixNano(), 10)
}

type incidentLink struct {
	ID     string `json:"id"`
	Status string `json:"status,omitempty"`
}

func (s *alertService) incidentLinks() map[string]incidentLink {
	links := make(map[string]incidentLink)
	add := func(record, rule string, since time.Time) {
		link := incidentLink{ID: incidentID(rule, since)}
		if actions := s.book.Handling[link.ID].Actions; len(actions) > 0 {
			link.Status = actions[0].Status
		}
		links[record] = link
	}
	for _, e := range s.book.Events {
		add(e.ID, e.RuleID, e.Since)
	}
	for rule, run := range s.runs {
		if run.Fired != nil && run.Since != nil {
			add(rule, rule, *run.Since)
		}
	}
	return links
}

func (s *alertService) pruneHandling(b *alertBook) {
	if len(b.Handling) == 0 {
		return
	}
	keep := map[string]incidentHistory{}
	retain := func(id string, since time.Time) {
		key := incidentID(id, since)
		if h, ok := b.Handling[key]; ok {
			keep[key] = h
		}
	}
	for _, e := range b.Events {
		retain(e.RuleID, e.Since)
	}
	for id, run := range s.runs {
		if run.Fired != nil && run.Since != nil {
			retain(id, *run.Since)
		}
	}
	for id, c := range b.Open {
		retain(id, c.Since)
	}
	b.Handling = keep
}

type incidentEdit struct {
	Version *uint64 `json:"version"`
	Status  string  `json:"status"`
	Note    string  `json:"note"`
}

func (s *alertService) incidentHTTP(w http.ResponseWriter, r *http.Request) {
	user := teamIdentity(r)
	if user.Role != "admin" || user.Name == "" {
		fail(w, 403, teamDenied)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("id")
	var edit *incidentEdit
	if r.Method == "POST" {
		edit = &incidentEdit{}
		if !decode(w, r, edit) {
			return
		}
		if edit.Version == nil || !validIncidentAction(edit.Status, edit.Note) {
			fail(w, 400, errors.New("需提供版本和处理状态，备注最多 300 字且不能含异常控制字符"))
			return
		}
		edit.Note = strings.TrimSpace(edit.Note)
	}
	s.mu.Lock()
	history, code, err := s.handleIncident(id, user.Name, edit)
	s.mu.Unlock()
	if code != 404 {
		target := id
		if edit != nil {
			target = edit.Status + " · " + id
		}
		teamTarget(r, target)
	}
	if err != nil {
		fail(w, code, err)
		return
	}
	respond(w, code, history)
}

// Stage both the map and the log so an I/O error cannot publish a change.
// Versions continue increasing when the oldest note rolls out.
func (s *alertService) handleIncident(id, actor string, edit *incidentEdit) (incidentHistory, int, error) {
	found := false
	for _, link := range s.incidentLinks() {
		if link.ID == id {
			found = true
			break
		}
	}
	if !found {
		return incidentHistory{}, 404, errors.New("告警已超出保留范围，请刷新列表")
	}
	h := s.book.Handling[id]
	if h.Actions == nil {
		h.Actions = []incidentAction{}
	}
	if edit == nil {
		return h, 200, nil
	}
	if *edit.Version != h.Version {
		return h, 409, errors.New("处理记录已更新，请重新加载后提交")
	}
	if len(h.Actions) > 0 && h.Actions[0].Status == edit.Status && edit.Note == "" {
		return h, 400, errors.New("状态没有变化，请补充备注")
	}
	b := s.book
	b.Handling = maps.Clone(b.Handling)
	if b.Handling == nil {
		b.Handling = map[string]incidentHistory{}
	}
	a := incidentAction{Actor: actor, At: time.Now().UTC(), Status: edit.Status, Note: edit.Note}
	h.Actions = append([]incidentAction{a}, h.Actions[:min(len(h.Actions), maxIncidentActions-1)]...)
	h.Version++
	b.Handling[id] = h
	if err := s.save(b); err != nil {
		return incidentHistory{}, 503, err
	}
	return h, 200, nil
}
