package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sampleProfile() profile {
	return profile{config: config{Name: "fixture", Host: "db.example.invalid", User: "reader", Password: rand.Text(), Kind: "postgres", Database: "sandbox", Port: 5432, TLS: true}, Environment: "prod", Owner: "oncall"}
}

func TestProfileStorageAndAPI(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state")
	h := &hub{}
	if err := startProfiles(h, state); err != nil {
		t.Fatal(err)
	}
	defer h.close()
	r := h.profiles
	if _, err := os.Stat(r.disk.keyPath); !os.IsNotExist(err) {
		t.Fatal("unexpected key before saving")
	}
	server := handler(h)
	p := sampleProfile()
	invoke := func(method, path string, body any, want int) []byte {
		t.Helper()
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(method, "http://127.0.0.1:7788/api/profiles"+path, bytes.NewReader(raw))
		req.Header.Set("X-DataDeck", "1")
		res := httptest.NewRecorder()
		server.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("%s status=%d", method, res.Code)
		}
		if bytes.Contains(res.Body.Bytes(), []byte(p.Password)) || strings.Contains(res.Body.String(), `"password":`) {
			t.Fatal("secret returned")
		}
		return res.Body.Bytes()
	}
	saved := invoke("POST", "", p, 200)
	var view profileSummary
	if json.Unmarshal(saved, &view) != nil || !view.HasPassword || view.ID == "" {
		t.Fatal("missing profile")
	}
	id := view.ID
	invoke("GET", "", nil, 200)
	invoke("POST", "", p, 400)
	for _, path := range []string{r.disk.keyPath, r.disk.path} {
		st, err := os.Stat(path)
		if err != nil || st.Mode().Perm() != 0600 {
			t.Fatal("expected private file")
		}
		data, err := os.ReadFile(path)
		if err != nil || bytes.Contains(data, []byte(p.Host)) || bytes.Contains(data, []byte(p.Password)) {
			t.Fatal("private data at rest")
		}
	}
	before, err := r.disk.load()
	if err != nil || len(before) != 1 || before[0] != pWithID(p, id) {
		t.Fatal("round trip failed")
	}
	update := p
	update.Password = ""
	update.Host = "other.invalid"
	invoke("PUT", "/"+id, update, 400)
	update.Host = p.Host
	update.Owner = "next"
	invoke("PUT", "/"+id, update, 200)
	if r.records[0].Password != p.Password {
		t.Fatal("metadata edit cleared password")
	}
	update.Writable = true
	invoke("PUT", "/"+id, update, 400)
	invoke("PUT", "/"+id, profileEdit{profile: update, Confirm: p.Name}, 400)
	update.Writable = false
	update.Startup = true
	invoke("PUT", "/"+id, profileEdit{profile: update, Forget: true}, 400)
	update.Startup = false
	invoke("PUT", "/"+id, profileEdit{profile: update, Forget: true}, 200)
	if r.records[0].Password != "" {
		t.Fatal("clear failed")
	}
	invoke("DELETE", "/"+id, nil, 200)
	if parsed, err := r.disk.load(); err != nil || len(parsed) != 0 {
		t.Fatal("delete failed")
	}
}

func pWithID(p profile, id string) profile { p.ID = id; return p }

func TestProfileDeferredPassword(t *testing.T) {
	for _, kind := range []string{"kafka", "elasticsearch", "mongodb", "rabbitmq", "rocketmq"} {
		t.Run(kind, func(t *testing.T) {
			h := &hub{}
			state := filepath.Join(t.TempDir(), "state")
			if err := startProfiles(h, state); err != nil {
				t.Fatal(err)
			}
			defer h.close()
			p := sampleProfile()
			p.Kind = kind
			if kind == "kafka" {
				p.SASL = "scram-sha-256"
			}
			noUser := p
			noUser.User = ""
			if noUser.validate() == nil {
				t.Fatal("accepted password without username")
			}
			r := h.profiles
			saved, err := r.edit("", profileEdit{profile: p})
			if err != nil || !saved.HasPassword || saved.Password != "" {
				t.Fatal("unable to save authenticated profile")
			}
			p.Startup = true
			if _, err := r.edit(saved.ID, profileEdit{profile: p, Forget: true}); err == nil {
				t.Fatal("enabled startup without a saved password")
			}
			p.Startup = false
			view, err := r.edit(saved.ID, profileEdit{profile: p, Forget: true})
			if err != nil || view.HasPassword || view.Password != "" || view.User != p.User {
				t.Fatal("unable to remove password while retaining the username")
			}
			restarted := &hub{}
			if err := startProfiles(restarted, state); err != nil {
				t.Fatal(err)
			}
			defer restarted.close()
			r = restarted.profiles
			if len(r.records) != 1 || r.records[0].Password != "" || r.records[0].User != p.User {
				t.Fatal("deferred profile did not round trip")
			}
			cfg := r.records[0].config
			if cfg.normalize() == nil {
				t.Fatal("live connection accepted an incomplete credential")
			}
			once := rand.Text()
			r.open = func(_ context.Context, c config) (*source, error) {
				if c.Password != once || c.User != p.User || c.Kind != kind || c.normalize() != nil {
					t.Fatal("one-time password missing from the connection")
				}
				// There is no real driver behind this probe.
				return &source{Info: info{ID: rand.Text(), Name: c.Name}}, nil
			}
			for _, connect := range []bool{false, true} {
				if _, err := r.run(t.Context(), saved.ID, once, connect); err != nil {
					t.Fatal(err)
				}
			}
			records, err := r.disk.load()
			if err != nil || records[0].Password != "" || r.records[0].Password != "" || r.list()[0].HasPassword {
				t.Fatal("one-time password persisted")
			}
		})
	}
}

func TestProfileImportCredentials(t *testing.T) {
	for _, kind := range []string{"elasticsearch", "mongodb", "rabbitmq", "rocketmq", "kafka"} {
		for _, user := range []string{"reader", ""} {
			row := []string{"fixture", kind, "测试", "example.invalid", "1234", "", user, "是", "", "", "", "", ""}
			raw := strings.Join(profileColumns, ",") + "\n" + strings.Join(row, ",")
			profiles, err := parseProfiles([]byte(raw))
			if (kind == "kafka" && user != "") || (kind == "rabbitmq" && user == "") {
				if err == nil {
					t.Errorf("%s accepted an unsupported import", kind)
				}
				continue
			}
			if err != nil || len(profiles) != 1 || profiles[0].User != user || profiles[0].Password != "" {
				t.Fatalf("%s did not preserve import credentials", kind)
			}
			if err := profiles[0].normalize(); (err != nil) != (user != "") {
				t.Errorf("%s unexpected live credential requirements", kind)
			}
		}
	}
}

func TestProfileDiskFailure(t *testing.T) {
	h := &hub{}
	state := filepath.Join(t.TempDir(), "state")
	if err := startProfiles(h, state); err != nil {
		t.Fatal(err)
	}
	defer h.close()
	r := h.profiles
	if _, err := r.edit("", profileEdit{profile: sampleProfile()}); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(r.disk.path)
	key, _ := os.ReadFile(r.disk.keyPath)
	if err := os.WriteFile(r.disk.keyPath, make([]byte, 32), 0600); err != nil {
		t.Fatal(err)
	}
	if err := startProfiles(&hub{}, state); err == nil {
		t.Fatal("wrong key accepted")
	}
	if err := r.remove(r.records[0].ID); !errors.Is(err, errProfileKey) {
		t.Fatal("write accepted changed key")
	}
	if err := os.Rename(r.disk.keyPath, r.disk.keyPath+".old"); err != nil {
		t.Fatal(err)
	}
	if err := r.remove(r.records[0].ID); !errors.Is(err, errProfileKey) {
		t.Fatal("write regenerated missing key")
	}
	if check, err := os.ReadFile(r.disk.path); err != nil || !bytes.Equal(check, raw) {
		t.Fatal("overwrote encrypted data")
	}
	if err := os.WriteFile(r.disk.keyPath, key, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.disk.path, raw[:len(raw)/2], 0600); err != nil {
		t.Fatal(err)
	}
	if err := startProfiles(&hub{}, state); err == nil {
		t.Fatal("broken state accepted")
	}
	r.disk.path = t.TempDir()
	if err := r.remove(r.records[0].ID); err == nil || len(r.records) != 1 {
		t.Fatal("failed write mutated registry")
	}
}

func TestProfileChecksAndBusyGuard(t *testing.T) {
	h := &hub{}
	if err := startProfiles(h, ""); err != nil {
		t.Fatal(err)
	}
	defer h.close()
	r := h.profiles
	p := sampleProfile()
	view, err := r.edit("", profileEdit{profile: p})
	if err != nil {
		t.Fatal(err)
	}
	started, finish := make(chan struct{}), make(chan struct{})
	r.open = func(ctx context.Context, c config) (*source, error) {
		close(started)
		<-finish
		return nil, errors.New("fixture unavailable")
	}
	done := make(chan struct{})
	go func() { defer close(done); r.run(t.Context(), view.ID, "", false) }()
	<-started
	if !r.list()[0].Busy {
		t.Error("expected check in progress")
	}
	if _, err = r.edit(view.ID, profileEdit{profile: p}); err == nil {
		t.Error("edit during check")
	}
	if err = r.remove(view.ID); err == nil {
		t.Error("removed busy record")
	}
	close(finish)
	<-done
	if r.list()[0].Check.Error == "" || len(h.list()) != 0 {
		t.Fatal("failed check registered connection")
	}
}

func TestProfileImports(t *testing.T) {
	row := []string{"orders", "PostgreSQL", "预发", "example.invalid", "5432", "db", "reader", "是", "billing", "ops", "operator", "alpha", "example"}
	csv := strings.Join(profileColumns, ",") + "\n" + strings.Join(row, ",")
	rows, err := parseProfiles([]byte(csv))
	if err != nil || len(rows) != 1 || rows[0].Writable || rows[0].Startup || !rows[0].TLS {
		t.Fatal("bad CSV import")
	}
	h := &hub{}
	if err = startProfiles(h, ""); err != nil {
		t.Fatal(err)
	}
	defer h.close()
	r := h.profiles
	if err = r.importProfiles(rows, false); err != nil || len(r.list()) != 0 {
		t.Fatal("preview saved changes")
	}
	if err = r.importProfiles(append(rows, rows...), true); err == nil || len(r.list()) != 0 {
		t.Fatal("duplicate saved partial changes")
	}
	if err = r.importProfiles(rows, true); err != nil || len(r.list()) != 1 || len(h.list()) != 0 {
		t.Fatal("import created active source")
	}
	for _, bad := range []string{csv + ",password", strings.Replace(csv, "用户名", "密码", 1), strings.Replace(csv, "是", "unknown", 1), strings.Replace(csv, "5432", "0", 1)} {
		if _, err = parseProfiles([]byte(bad)); err == nil {
			t.Fatal("bad template accepted")
		}
	}
	workbook := func(formula string) []byte {
		var b bytes.Buffer
		z := zip.NewWriter(&b)
		add := func(file, data string) {
			w, err := z.Create(file)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = w.Write([]byte(data)); err != nil {
				t.Fatal(err)
			}
		}
		add("xl/workbook.xml", `<workbook xmlns:r="urn:fixture"><sheets><sheet r:id="first"/></sheets></workbook>`)
		add("xl/_rels/workbook.xml.rels", `<Relationships><Relationship Id="first" Target="worksheets/sheet2.xml"/></Relationships>`)
		add("xl/sharedStrings.xml", `<sst><si><t>orders</t></si></sst>`)
		var sheet strings.Builder
		sheet.WriteString("<worksheet><sheetData>")
		for i, cells := range [][]string{profileColumns, row} {
			sheet.WriteString("<row>")
			for j, cell := range cells {
				if i == 1 && j == 0 {
					fmt.Fprintf(&sheet, `<c r="A2" t="s">%s<v>0</v></c>`, formula)
					continue
				}
				fmt.Fprintf(&sheet, `<c r="%c%d" t="inlineStr"><is><t>%s</t></is></c>`, 'A'+j, i+1, cell)
			}
			sheet.WriteString("</row>")
		}
		add("xl/worksheets/sheet2.xml", sheet.String()+"</sheetData></worksheet>")
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		return b.Bytes()
	}
	excel, err := parseProfiles(workbook(""))
	if err != nil || len(excel) != 1 || excel[0] != rows[0] {
		t.Fatal("Excel and CSV disagree")
	}
	if _, err = parseProfiles(workbook("<f>1+1</f>")); err == nil {
		t.Fatal("formula accepted")
	}
}
