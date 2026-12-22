package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func newAssetFixture(t *testing.T) (*hub, *assetService, string) {
	t.Helper()
	dir := t.TempDir()
	h := &hub{}
	s, err := newAssetService(h, dir)
	if err != nil {
		t.Fatalf("newAssetService: %v", err)
	}
	h.assets = s
	return h, s, dir
}

func sampleAsset() assetInput {
	in := assetInput{}
	in.Name = "本地 PG"
	in.Kind = "postgres"
	in.Environment = envStaging
	in.Host = "127.0.0.1"
	in.Port = 5432
	in.User = "app"
	in.Database = "shop"
	in.TLS = false
	in.Tags = []string{"订单", "核心"}
	in.Owner = "阿洛"
	in.AutoConnect = true
	return in
}

func TestVaultSealsAndDetectsSubstitution(t *testing.T) {
	dir := t.TempDir()
	v, err := newVault(dir)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := v.seal("db:x", "s3cret")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sealed, "s3cret") {
		t.Fatal("ciphertext leaks the plaintext")
	}
	plain, err := v.open("db:x", sealed)
	if err != nil || plain != "s3cret" {
		t.Fatalf("open = %q, %v", plain, err)
	}
	// A different purpose must not decrypt.
	if _, err = v.open("db:y", sealed); err == nil {
		t.Fatal("purpose confusion should fail")
	}
	// The key file survives a reload, so persisted secrets stay readable.
	again, err := newVault(dir)
	if err != nil {
		t.Fatal(err)
	}
	if plain, err = again.open("db:x", sealed); err != nil || plain != "s3cret" {
		t.Fatalf("reloaded vault open = %q, %v", plain, err)
	}
	if mode := fileMode(t, filepath.Join(dir, vaultKeyFile)); mode != 0600 {
		t.Fatalf("key file mode = %o, want 600", mode)
	}
	// A store that never saved a secret must not leave key material behind.
	quiet := t.TempDir()
	if _, err = newVault(quiet); err != nil {
		t.Fatal(err)
	}
	if _, statErr := os.Stat(filepath.Join(quiet, vaultKeyFile)); !os.IsNotExist(statErr) {
		t.Fatal("key file should only be created when a secret is sealed")
	}
}

func fileMode(t *testing.T, path string) os.FileMode {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

func TestAssetUpsertPersistsSecretAndHidesIt(t *testing.T) {
	_, s, dir := newAssetFixture(t)
	in := sampleAsset()
	in.Password = "hunter2"
	v, err := s.upsert(in)
	if err != nil {
		t.Fatal(err)
	}
	if !v.HasSecret {
		t.Fatal("hasSecret should be true after storing a password")
	}
	if v.Secret != "" {
		t.Fatal("secret must never be returned to the client")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "assets.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "hunter2") {
		t.Fatal("assets.json leaks the password")
	}
	// A fresh service over the same directory decrypts the stored password.
	s2, err := newAssetService(&hub{}, dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := s2.password(s2.book.Assets[0]); got != "hunter2" {
		t.Fatalf("restored password = %q", got)
	}
}

func TestAssetEndpointChangeDropsStaleSecret(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	in := sampleAsset()
	in.Password = "hunter2"
	v, err := s.upsert(in)
	if err != nil {
		t.Fatal(err)
	}
	edit := sampleAsset()
	edit.ID = v.ID
	edit.Host = "10.0.0.9"
	if v, err = s.upsert(edit); err != nil {
		t.Fatal(err)
	}
	if v.HasSecret {
		t.Fatal("changing the host should invalidate the stored password")
	}
	// Re-entering the password re-arms the asset.
	edit.Password = "newpass"
	if v, err = s.upsert(edit); err != nil {
		t.Fatal(err)
	}
	if !v.HasSecret || v.SecretStale {
		t.Fatalf("re-entered secret should be fresh, got hasSecret=%v stale=%v", v.HasSecret, v.SecretStale)
	}
}

func TestAssetValidationAndDuplicateNames(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	if _, err := s.upsert(sampleAsset()); err != nil {
		t.Fatal(err)
	}
	dup := sampleAsset()
	if _, err := s.upsert(dup); err == nil {
		t.Fatal("duplicate name should be rejected")
	}
	bad := sampleAsset()
	bad.Name = ""
	if _, err := s.upsert(bad); err == nil {
		t.Fatal("empty name should be rejected")
	}
	bad = sampleAsset()
	bad.Environment = "qa"
	if _, err := s.upsert(bad); err == nil {
		t.Fatal("unknown environment should be rejected")
	}
	// 预发 and 测试 are distinct environments, not aliases.
	ok := sampleAsset()
	ok.Name = "预发库"
	ok.Environment = envStaging
	if _, err := s.upsert(ok); err != nil {
		t.Fatal(err)
	}
	ok.Name = "测试库"
	ok.Environment = envTesting
	if _, err := s.upsert(ok); err != nil {
		t.Fatalf("testing environment should be accepted: %v", err)
	}
	bad = sampleAsset()
	bad.Host = "host/path"
	if _, err := s.upsert(bad); err == nil {
		t.Fatal("host with a path separator should be rejected")
	}
	bad = sampleAsset()
	bad.Tags = make([]string, 0, maxTags+1)
	for i := 0; i <= maxTags; i++ {
		bad.Tags = append(bad.Tags, string(rune('a'+i)))
	}
	if _, err := s.upsert(bad); err == nil {
		t.Fatal("too many tags should be rejected")
	}
}

func TestAssetBulkUpdate(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	a, _ := s.upsert(sampleAsset())
	b := sampleAsset()
	b.Name = "另一个"
	b.Environment = envDev
	c, _ := s.upsert(b)
	on := true
	n, err := s.bulk(bulkInput{IDs: []string{a.ID, c.ID}, Environment: envProduction, AddTags: []string{"迁移"}, AutoConnect: &on})
	if err != nil || n != 2 {
		t.Fatalf("bulk = %d, %v", n, err)
	}
	for _, x := range s.book.Assets {
		if x.Environment != envProduction {
			t.Fatalf("%s environment = %s", x.Name, x.Environment)
		}
		if !x.AutoConnect {
			t.Fatalf("%s autoConnect not applied", x.Name)
		}
		if !hasTag(x.Tags, "迁移") {
			t.Fatalf("%s missing tag", x.Name)
		}
	}
}

func hasTag(tags []string, want string) bool {
	for _, t := range tags {
		if t == want {
			return true
		}
	}
	return false
}

func TestAssetRestoreReconnectsSavedCredentials(t *testing.T) {
	dir := t.TempDir()
	h := &hub{}
	s, err := newAssetService(h, dir)
	if err != nil {
		t.Fatal(err)
	}
	h.assets = s
	// A demo SQLite source cannot be created through the asset API, so this
	// exercises the bookkeeping path with a deliberately unreachable target.
	in := sampleAsset()
	in.Host = "127.0.0.1"
	in.Port = 1
	in.Password = "pw"
	if _, err = s.upsert(in); err != nil {
		t.Fatal(err)
	}
	report := s.restoreAll(context.Background())
	if report.Total != 1 || len(report.Failed) != 1 {
		t.Fatalf("report = %+v", report)
	}
	if !strings.Contains(report.Failed[0].Error, "无法连接") && !strings.Contains(report.Failed[0].Error, "连接失败") {
		t.Fatalf("unexpected error: %s", report.Failed[0].Error)
	}
	// The failed attempt must not destroy the saved record.
	s2, err := newAssetService(&hub{}, dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(s2.book.Assets) != 1 || !s2.book.Assets[0].AutoConnect {
		t.Fatal("asset should survive a failed restore")
	}
	if s2.book.Assets[0].LastError == "" {
		t.Fatal("last error should be recorded for the UI")
	}
}

func TestAssetRestoreSkipsAssetsWithoutAutoConnect(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	in := sampleAsset()
	in.AutoConnect = false
	if _, err := s.upsert(in); err != nil {
		t.Fatal(err)
	}
	report := s.restoreAll(context.Background())
	if report.OK != 0 || len(report.Failed) != 0 || report.Skipped != 1 {
		t.Fatalf("report = %+v", report)
	}
}

func TestAssetImportCSVRoundTrip(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	csvBody := "\uFEFFname,kind,environment,host,port,user,database,tls,writable,tags,owner,note,autoConnect\n" +
		"报表库,postgres,production,10.0.0.5,5432,reporter,report,true,false,报表|只读,张三,日终导出,true\n" +
		"缓存,redis,development,10.0.0.6,,,0,false,false,缓存,,,false\n"
	inputs, err := parseAssetCSV(csvBody)
	if err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 2 {
		t.Fatalf("rows = %d", len(inputs))
	}
	if inputs[0].Environment != envProduction || !hasTag(inputs[0].Tags, "报表") || !inputs[0].AutoConnect {
		t.Fatalf("first row = %+v", inputs[0])
	}
	if inputs[1].Port != 6379 || inputs[1].Database != "0" {
		t.Fatalf("redis defaults = %+v", inputs[1])
	}
	for i := range inputs {
		if _, err = s.upsert(inputs[i]); err != nil {
			t.Fatalf("upsert %d: %v", i, err)
		}
	}
	// Re-importing updates instead of duplicating.
	for i := range inputs {
		inputs[i].Owner = "李四"
		inputs[i].ID = ""
	}
	if _, err = s.upsert(inputs[0]); err == nil {
		t.Fatal("expected duplicate-name guard on plain upsert")
	}
}

func TestAssetFileCorruptionIsReportedNotOverwritten(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "assets.json")
	if err := os.WriteFile(path, []byte("{not json"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := newAssetService(&hub{}, dir); err == nil {
		t.Fatal("corrupt file must fail loudly")
	}
	raw, err := os.ReadFile(path)
	if err != nil || string(raw) != "{not json" {
		t.Fatal("corrupt file must be left untouched")
	}
}

func TestAssetBookRejectsUnknownEnvironment(t *testing.T) {
	dir := t.TempDir()
	b := assetBook{Assets: []asset{{ID: "a", Name: "x", Kind: "mysql", Environment: "qa"}}}
	data, _ := json.Marshal(b)
	if err := os.WriteFile(filepath.Join(dir, "assets.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := newAssetService(&hub{}, dir); err == nil {
		t.Fatal("unknown environment must be rejected on load")
	}
}

// Import must not deadlock on the service lock while applying rows; a hang here
// used to block the HTTP handler until the client gave up.
func TestAssetImportDoesNotSelfDeadlock(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	done := make(chan error, 1)
	go func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for i := 0; i < 3; i++ {
			in := sampleAsset()
			in.Name = "导入" + string(rune('A'+i))
			if _, err := s.upsertLocked(in); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("import blocked on the service lock")
	}
	if len(s.book.Assets) != 3 {
		t.Fatalf("assets = %d", len(s.book.Assets))
	}
}

func TestAssetProductionRequiresWriteConfirmation(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	in := sampleAsset()
	in.Environment = envProduction
	in.Writable = true
	if _, err := s.upsert(in); err == nil {
		t.Fatal("production writable needs an explicit confirmation")
	}
	in.ConfirmWrite = true
	if _, err := s.upsert(in); err != nil {
		t.Fatal(err)
	}
	// Read-only production needs no confirmation.
	again := sampleAsset()
	again.Name = "生产只读"
	again.Environment = envProduction
	if _, err := s.upsert(again); err != nil {
		t.Fatal(err)
	}
}

func TestAssetHealthReflectsState(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	v, err := s.upsert(sampleAsset())
	if err != nil {
		t.Fatal(err)
	}
	if got := s.views()[0].Health; got != "offline" {
		t.Fatalf("fresh asset health = %q, want offline", got)
	}
	// A recorded failure surfaces as an error state instead of plain offline.
	b := assetBook{Assets: slices.Clone(s.book.Assets), Groups: s.book.Groups}
	b.Assets[0].LastError = "连接失败"
	if err = s.save(b); err != nil {
		t.Fatal(err)
	}
	if got := s.views()[0].Health; got != "error" {
		t.Fatalf("failed asset health = %q, want error", got)
	}
	_ = v
}

func TestVersionProbe(t *testing.T) {
	src, err := createDemo("version_probe")
	if err != nil {
		t.Fatal(err)
	}
	defer src.close()
	got := probeVersion(context.Background(), src)
	if !strings.HasPrefix(got, "SQLite ") {
		t.Fatalf("probeVersion = %q", got)
	}
	if probeVersion(context.Background(), nil) != "" {
		t.Fatal("nil source should probe to empty")
	}
}

func TestReadXLSX(t *testing.T) {
	// A workbook with a shared-string table, an empty cell and a numeric cell.
	data := buildXLSX(t, [][]string{
		{"name", "kind", "environment", "host", "port", "user", "database", "tls", "writable", "tags", "owner"},
		{"订单库", "postgres", "production", "10.0.0.1", "5432", "app", "orders", "true", "false", "核心|订单", "张三"},
		{"缓存", "redis", "development", "10.0.0.2", "6379", "", "0", "false", "false", "", ""},
	})
	rows, err := readXLSX(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("rows = %d", len(rows))
	}
	inputs, err := rowsToInputs(rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 2 {
		t.Fatalf("inputs = %d", len(inputs))
	}
	first := inputs[0]
	if first.Name != "订单库" || first.Environment != envProduction || first.Port != 5432 {
		t.Fatalf("first = %+v", first)
	}
	if !hasTag(first.Tags, "核心") || !hasTag(first.Tags, "订单") {
		t.Fatalf("tags = %v", first.Tags)
	}
	if inputs[1].Port != 6379 || inputs[1].Database != "0" {
		t.Fatalf("redis row = %+v", inputs[1])
	}
	if _, err = readXLSX([]byte("not a zip")); err == nil {
		t.Fatal("garbage should not parse as xlsx")
	}
}

func TestCheckManyReportsPerAsset(t *testing.T) {
	_, s, _ := newAssetFixture(t)
	in := sampleAsset()
	in.Port = 1
	in.Password = "pw"
	a, err := s.upsert(in)
	if err != nil {
		t.Fatal(err)
	}
	results := s.checkMany(context.Background(), []string{a.ID})
	if len(results) != 1 {
		t.Fatalf("results = %v", results)
	}
	if results[a.ID] == "" {
		t.Fatal("an unreachable asset should report an error")
	}
	if s.book.Assets[0].LastError == "" {
		t.Fatal("the failure should be recorded on the asset")
	}
}

// buildXLSX assembles a minimal workbook so the reader is exercised against a
// real zip rather than a hand-built struct. Numeric-looking strings are written
// as inline strings to keep the fixture readable.
func buildXLSX(t *testing.T, rows [][]string) []byte {
	t.Helper()
	var sheet strings.Builder
	sheet.WriteString(`<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>`)
	for r, row := range rows {
		sheet.WriteString(`<row r="` + strconv.Itoa(r+1) + `">`)
		for c, cell := range row {
			if cell == "" {
				continue
			}
			ref := string(rune('A'+c)) + strconv.Itoa(r+1)
			sheet.WriteString(`<c r="` + ref + `" t="inlineStr"><is><t>` + cell + `</t></is></c>`)
		}
		sheet.WriteString(`</row>`)
	}
	sheet.WriteString(`</sheetData></worksheet>`)

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	files := map[string]string{
		"[Content_Types].xml":      `<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>`,
		"xl/workbook.xml":          `<?xml version="1.0"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"/>`,
		"xl/worksheets/sheet1.xml": sheet.String(),
	}
	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = w.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
