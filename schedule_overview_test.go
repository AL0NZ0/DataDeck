package main

import (
	"crypto/rand"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestScheduleOverview(t *testing.T) {
	base, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer base.close()
	// No scheduler goroutines or external connections in this fixture.
	h := &hub{sources: base.sources}
	a, b, c := h.get("shop_demo"), h.get("sync_demo"), h.get("ops_demo")
	a.endpoint = "fixture-private-endpoint"
	a.identity = "fixture-private-source"
	now := time.Now().Truncate(time.Second)
	next := now.Add(10 * time.Minute)
	edge := next.Add(scheduleWindow)
	later := edge.Add(scheduleWindow + time.Nanosecond)
	interval := schedule{Type: "interval", Minutes: 10}
	j := &syncJob{jobData: jobData{ID: "copy", SourceName: a.Info.Name, TargetName: b.Info.Name,
		syncSpec: syncSpec{Name: "copy", Schedule: interval}},
		SourceIdentity: a.identity, TargetIdentity: b.identity, next: next, approval: approval{token: "fixture-private-token"}}
	h.jobs = &syncService{h: h, jobs: []*syncJob{j, {jobData: jobData{ID: "manual", syncSpec: syncSpec{Schedule: schedule{Type: "manual"}}}}}}
	h.backups = &backupService{h: h, backupCatalog: backupCatalog{Plans: []backupPlan{
		{ID: "archive", SourceName: a.Info.Name, Identity: a.identity, Enabled: true, Next: &edge,
			backupSchedule: backupSchedule{backupRequest: backupRequest{Source: a.Info.ID}, At: edge.Format("15:04")}},
		{ID: "paused", SourceName: b.Info.Name, Next: &next},
		{ID: "missing", SourceName: "disconnected", Next: &next, Enabled: true},
	}}}
	h.inspection = &inspectionService{h: h, states: map[string]*inspectionState{
		inspectionKey(a): {sourceID: a.Info.ID, Enabled: true, Next: &later},
		inspectionKey(c): {sourceID: c.Info.ID},
	}}
	auto := &storedAutomation{automationJob: automationJob{ID: "checks", SourceName: c.Info.Name, TargetName: b.Info.Name,
		automationSpec: automationSpec{Name: "check", Kind: "compare", Source: c.Info.ID, Target: b.Info.ID, Schedule: interval, SQL: "fixture-private-query"}},
		SourceKey: historyKey(c), TargetKey: historyKey(b), enabled: true, next: &edge}
	h.automation = &automationService{h: h, jobs: []*storedAutomation{auto}}
	order := changeRecord{changeOrder: changeOrder{ID: "order", Status: "scheduled", Name: b.Info.Name,
		RunAt: &next, Expires: now.Add(20 * time.Minute), changeRisk: changeRisk{Shape: "fixture-private-shape"}},
		Source: b.Info.ID, Identity: historyKey(b), statement: "fixture-private-write"}
	expired := order
	expired.ID, expired.Expires = "expired", now
	done := order
	done.ID, done.Status = "done", "success"
	h.changes = &changeService{h: h, records: []changeRecord{order, expired, done}}
	read := func() map[string]scheduleEntry {
		t.Helper()
		view := h.scheduleOverview(now)
		if len(view.Tasks) != 8 || view.WindowMinutes != 5 {
			t.Fatalf("unexpected schedule counts %d", len(view.Tasks))
		}
		rows := map[string]scheduleEntry{}
		var previous time.Time
		for _, r := range view.Tasks {
			if r.Next != nil {
				if r.Next.Before(previous) {
					t.Fatal("out of order")
				}
				previous = *r.Next
			}
			rows[r.ID] = r
		}
		raw, err := json.Marshal(view)
		if err != nil || strings.Contains(string(raw), "fixture-private") || strings.Contains(string(raw), historyKey(b)) {
			t.Fatal("unexpected private schedule detail")
		}
		return rows
	}
	rows := read()
	for _, id := range []string{"copy", "archive", "checks", "order"} {
		row := rows[id]
		if row.Status != "enabled" || row.Conflict == nil || row.Conflict.ID == id || rows[row.Conflict.ID].Kind != row.Conflict.Kind {
			t.Fatalf("missing shared-endpoint conflict for %s", id)
		}
	}
	for id, status := range map[string]string{a.Info.ID: "enabled", "missing": "unavailable", "expired": "unavailable", "paused": "paused"} {
		if rows[id].Status != status || rows[id].Conflict != nil {
			t.Fatalf("unexpected status or conflict for %s", id)
		}
	}
	if h.changes.records[1].Status != "scheduled" || j.approval.token == "" || j.next != next || len(h.inspection.states) != 2 {
		t.Fatal("read changed an authorization, timer or inspection state")
	}
	j.Runs = []syncRecord{{Status: "interrupted", Error: "fixture-private", Started: now}}
	if pending := read()["copy"]; pending.Status != "review" || pending.Next != nil || pending.Conflict != nil {
		t.Fatal("pending sync review reported as scheduled")
	}
	j.Runs = nil
	j.running = &inFlight{}
	auto.Target = "reconnected"
	h.backups.active = &backupOperation{planID: "archive"}
	rows = read()
	for id, status := range map[string]string{"copy": "running", "archive": "running", "checks": "unavailable", "order": "enabled"} {
		if rows[id].Status != status || rows[id].Conflict != nil {
			t.Fatalf("running or rebound task counted in conflicts for %s", id)
		}
	}
}

func TestScheduleEndpointAliases(t *testing.T) {
	now := time.Now()
	later := now.Add(scheduleWindow)
	a := &source{Info: info{ID: "a", Name: "shared"}, endpoint: "same"}
	b := &source{Info: info{ID: "b", Name: "alias"}, endpoint: "same"}
	c := &source{Info: info{ID: "c", Name: "shared"}, endpoint: "different"}
	book := scheduleOverview{}
	book.add(scheduleEntry{scheduleRef: scheduleRef{"sync", "first"}}, a, nil, &now, false, true, true)
	book.add(scheduleEntry{scheduleRef: scheduleRef{"automation", "second"}}, b, nil, &later, false, true, true)
	book.add(scheduleEntry{scheduleRef: scheduleRef{"backup", "third"}}, c, nil, &now, false, true, true)
	book.markConflicts()
	for _, r := range book.Tasks {
		if (r.ID == "third") != (r.Conflict == nil) {
			t.Fatal("conflict followed name or connection ID instead of endpoint")
		}
	}
}

func TestScheduleAccess(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	pwd := rand.Text()
	h.team, err = newTeam(filepath.Join(t.TempDir(), "team.sqlite"), pwd, true)
	if err != nil {
		t.Fatal(err)
	}
	app := handler(h)
	const path = "/api/schedules"
	testMember{}.request(t, app, "GET", path, nil, 401)
	admin := teamSignIn(t, app, "admin", pwd)
	for _, role := range []string{"observer", "analyst"} {
		input := teamEdit{Name: "test_" + role, Role: role, Password: rand.Text(), Grants: []string{grantKey(h.sources[0])}}
		admin.request(t, app, "POST", "/api/team/users", input, 200)
		member := teamSignIn(t, app, input.Name, input.Password)
		member.request(t, app, "GET", path, nil, 403)
	}
	var out scheduleOverview
	data := admin.request(t, app, "GET", path, nil, 200).Body.Bytes()
	if json.Unmarshal(data, &out) != nil || out.Tasks == nil || len(out.Tasks) != 0 || out.ServerTime.IsZero() {
		t.Fatal("empty schedule snapshot")
	}
	admin.request(t, app, "POST", path, nil, 405)
}
