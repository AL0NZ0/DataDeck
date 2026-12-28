package main

import (
	"crypto/rand"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAlertIncidentHTTP(t *testing.T) {
	h, _ := testSync(t, "")
	bootstrap, pass := rand.Text(), rand.Text()
	var err error
	dir := t.TempDir()
	if h.team, err = newTeam(filepath.Join(dir, "team.db"), bootstrap, true); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "alerts.json")
	r := testAlertRule()
	r.ID = rand.Text()
	at := time.Now().Add(-time.Minute)
	firing := r.event(&alertRuntime{Since: &at}, at, "firing")
	firing.Delivery = "local"
	recovery := r.event(&alertRuntime{Since: &at}, time.Now(), "recovered")
	b := alertBook{Rules: []alertRule{}, Events: []alertEvent{*recovery, *firing}}
	if err := savePrivateJSON(path, b); err != nil {
		t.Fatal(err)
	}
	if h.alerts, err = newAlertService(h, path); err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	id := incidentID(r.ID, at)
	url := "/api/alerts/incidents/" + id
	testMember{}.request(t, app, "GET", url, nil, 401)
	admin := teamSignIn(t, app, "admin", bootstrap)
	admin.request(t, app, "POST", "/api/team/users", teamEdit{Name: "fixture", Password: pass, Role: "observer"}, 200)
	observer := teamSignIn(t, app, "fixture", pass)
	observer.request(t, app, "GET", url, nil, 403)
	observer.request(t, app, "POST", url, nil, 403)
	admin.request(t, app, "GET", url+"1", nil, 404)
	for _, in := range []map[string]any{
		{"status": "resolved"},
		{"version": 0, "status": "firing"},
		{"version": 0, "status": "working", "actor": "fixture"},
		{"version": 0, "status": "working", "note": strings.Repeat("字", 301)},
		{"version": 0, "status": "working", "note": "x\x00y"},
	} {
		admin.request(t, app, "POST", url, in, 400)
	}
	input := map[string]any{"version": 0, "status": "acknowledged", "note": "已完成初步核对"}
	admin.request(t, app, "POST", url, input, 200)
	admin.request(t, app, "POST", url, input, 409)
	admin.request(t, app, "POST", url, map[string]any{"version": 1, "status": "acknowledged"}, 400)
	admin.request(t, app, "POST", url, map[string]any{"version": 1, "status": "working"}, 200)
	admin.request(t, app, "POST", url, map[string]any{"version": 2, "status": "resolved"}, 200)
	list := admin.request(t, app, "GET", "/api/alerts", nil, 200).Body.String()
	if strings.Contains(list, "初步核对") || strings.Count(list, `"status":"resolved"`) != 2 {
		t.Fatal("resolution is not shared or notes leaked")
	}
	audit := admin.request(t, app, "GET", "/api/team/audit", nil, 200).Body.String()
	if strings.Contains(audit, "初步核对") || !strings.Contains(audit, "resolved · "+id) || !strings.Contains(audit, "GET /api/alerts/incidents/{id}") {
		t.Fatal("unexpected incident audit")
	}
	s, err := newAlertService(h, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	log := s.book.Handling[id]
	if log.Version != 3 || len(log.Actions) != 3 || log.Actions[2].Actor != "admin" || log.Actions[0].Status != "resolved" || log.Actions[2].Note != "已完成初步核对" || log.Actions[0].At.IsZero() {
		t.Fatal("history not persisted")
	}
	old, _ := json.Marshal(b.Events)
	stored, _ := json.Marshal(s.book.Events)
	if string(old) != string(stored) {
		t.Fatal("handling mutated event facts")
	}
}

func TestAlertIncidentRetention(t *testing.T) {
	at := time.Now()
	id := rand.Text()
	s := &alertService{runs: map[string]*alertRuntime{id: {Since: &at, Fired: &at}}}
	key := incidentID(id, at)
	for version := uint64(0); version < 25; version++ {
		if _, code, _ := s.handleIncident(key, "admin", &incidentEdit{Version: &version, Status: "resolved", Note: "核查"}); code != 200 {
			t.Fatal(code)
		}
	}
	if h := s.book.Handling[key]; len(h.Actions) != maxIncidentActions || h.Version != 25 || s.runs[id].Fired == nil {
		t.Fatal("history bound or metric state")
	}
	s.path = t.TempDir()
	v := uint64(25)
	if _, code, _ := s.handleIncident(key, "admin", &incidentEdit{Version: &v, Status: "working"}); code != 503 || s.book.Handling[key].Version != 25 {
		t.Fatal("failed save changed status")
	}
	s.path = ""
	next := at.Add(time.Hour)
	s.runs[id].Since = &next
	s.runs[id].Fired = &next
	if err := s.save(s.book); err != nil || len(s.book.Handling) != 0 || s.incidentLinks()[id].Status != "" {
		t.Fatal("separate incidents shared history")
	}
}
