package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Saved assets outlive the process. Passwords are sealed with the vault key and
// never returned to the browser; the UI only learns whether a secret exists.
const (
	envProduction = "production"
	envStaging    = "staging"
	envTesting    = "testing"
	envDev        = "development"

	maxAssets   = 200
	maxTags     = 12
	maxTagRunes = 20
)

// Order is deliberate: production first so the riskiest assets are never
// buried under development ones. Colour is a UI concern, kept next to the key.
var environments = []groupInfo{
	{envProduction, "生产", 0},
	{envStaging, "预发", 1},
	{envTesting, "测试", 2},
	{envDev, "开发", 3},
}

// Production defaults to read-only: writing there is an explicit decision.
func (a asset) readOnlyByDefault() bool { return a.Environment == envProduction && !a.Writable }

func validEnvironment(key string) bool {
	return slices.ContainsFunc(environments, func(g groupInfo) bool { return g.Key == key })
}

type groupInfo struct {
	Key   string `json:"key"`
	Name  string `json:"name"`
	Order int    `json:"order"`
}

// The asset is the persistent record. The runtime source is separate so that a
// failed reconnect never invalidates what the operator saved.
type asset struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Kind        string   `json:"kind"`
	Environment string   `json:"environment"`
	Host        string   `json:"host"`
	Port        int      `json:"port"`
	User        string   `json:"user"`
	Database    string   `json:"database"`
	TLS         bool     `json:"tls"`
	Writable    bool     `json:"writable"`
	Tags        []string `json:"tags"`
	// Business and Project are free-form metadata that mirror how operators
	// actually talk about a database, without turning grouping into a taxonomy.
	Business string `json:"business"`
	Project  string `json:"project"`
	Owner    string `json:"owner"`
	Note     string `json:"note"`
	// Version is refreshed on every successful probe so the asset list can show
	// what is actually running instead of what was configured years ago.
	Version       string     `json:"version,omitempty"`
	Secret        string     `json:"secret,omitempty"`        // sealed password
	SecretChecked string     `json:"secretChecked,omitempty"` // fingerprint of last verified secret
	AutoConnect   bool       `json:"autoConnect"`
	CreatedAt     time.Time  `json:"createdAt"`
	UpdatedAt     time.Time  `json:"updatedAt"`
	LastCheck     *time.Time `json:"lastCheck,omitempty"`
	LastError     string     `json:"lastError,omitempty"`
	LastLatencyMs float64    `json:"lastLatencyMs,omitempty"`
}

type assetView struct {
	asset
	Connected bool   `json:"connected"`
	SourceID  string `json:"sourceId,omitempty"`
	// Health is derived, never stored: online while connected, error after a
	// failed attempt, offline when nothing has been tried since startup.
	Health    string `json:"health"`
	HasSecret bool   `json:"hasSecret"`
	// A stale secret means the stored password no longer matches what the asset
	// was verified with, so an automatic reconnect may fail until it is reset.
	SecretStale bool `json:"secretStale"`
}

type assetBook struct {
	Assets []asset     `json:"assets"`
	Groups []groupInfo `json:"groups"`
}

type assetService struct {
	mu      sync.Mutex
	h       *hub
	path    string
	vault   *vault
	book    assetBook
	issue   string
	restore *restoreReport
}

type restoreReport struct {
	At      time.Time       `json:"at"`
	Total   int             `json:"total"`
	OK      int             `json:"ok"`
	Failed  []restoreFailed `json:"failed,omitempty"`
	Skipped int             `json:"skipped"`
}
type restoreFailed struct {
	Asset string `json:"asset"`
	Error string `json:"error"`
}

func newAssetService(h *hub, dir string) (*assetService, error) {
	s := &assetService{h: h, path: filepath.Join(dir, "assets.json")}
	v, err := newVault(dir)
	if err != nil {
		return nil, err
	}
	s.vault = v
	data, readErr := os.ReadFile(s.path)
	switch {
	case readErr == nil:
		var b assetBook
		if json.Unmarshal(data, &b) != nil {
			return nil, errors.New("资产文件已损坏，未覆盖原记录，请从备份恢复")
		}
		if err = s.normalize(&b); err != nil {
			return nil, err
		}
		s.book = b
	case !os.IsNotExist(readErr):
		return nil, errors.New("无法读取资产文件，请检查状态目录权限")
	}
	if len(s.book.Groups) == 0 {
		s.book.Groups = slices.Clone(environments)
	}
	return s, nil
}

func (s *assetService) normalize(b *assetBook) error {
	if len(b.Assets) > maxAssets {
		return errors.New("资产文件包含超过 200 条记录")
	}
	seen := map[string]bool{}
	for i := range b.Assets {
		a := &b.Assets[i]
		if a.ID == "" || seen[a.ID] {
			return errors.New("资产文件包含无效或重复的 ID")
		}
		seen[a.ID] = true
		if !validEnvironment(a.Environment) {
			return fmt.Errorf("资产 %q 的环境分组无效", a.Name)
		}
		if a.Tags == nil {
			a.Tags = []string{}
		}
	}
	return nil
}

func (s *assetService) find(id string) int {
	return slices.IndexFunc(s.book.Assets, func(a asset) bool { return a.ID == id })
}

func (s *assetService) save(b assetBook) error {
	if err := savePrivateJSON(s.path, b); err != nil {
		s.issue = "资产文件写入失败，请检查存储空间和权限"
		return errors.New(s.issue)
	}
	s.issue = ""
	s.book = b
	return nil
}

// identityFor mirrors the fingerprint openSource computes so sibling features
// (sync, alerts, inspection, backups) rebind automatically after a restart.
func identityFor(c config) string {
	addr := net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	endpoint := fmt.Sprintf("%x", sha256.Sum256([]byte(c.Kind+"\x00"+strings.ToLower(addr)+"\x00"+c.Database)))
	return fmt.Sprintf("%x", sha256.Sum256([]byte(endpoint+"\x00"+c.User+"\x00"+strconv.FormatBool(c.TLS))))
}

func assetConfig(a asset, password string) config {
	return config{
		Kind: a.Kind, Name: a.Name, Host: a.Host, Port: a.Port, User: a.User,
		Password: password, Database: a.Database, TLS: a.TLS, Writable: a.Writable,
	}
}

// password decrypts the stored secret. An empty result with a non-empty Secret
// means the key changed; the asset will need the password entered again.
func (s *assetService) password(a asset) string {
	if a.Secret == "" {
		return ""
	}
	pw, err := s.vault.open("db:"+a.ID, a.Secret)
	if err != nil {
		return ""
	}
	return pw
}

// runtimeKey identifies a live connection the same way the rest of the app does.
func runtimeKey(src *source) string {
	return src.Info.Kind + "\x00" + src.Info.Name + "\x00" + src.identity
}

func (s *assetService) views() []assetView {
	live := map[string]*source{}
	for _, i := range s.h.list() {
		if src := s.h.get(i.ID); src != nil && !src.Info.Demo {
			live[runtimeKey(src)] = src
		}
	}
	out := make([]assetView, 0, len(s.book.Assets))
	for _, a := range s.book.Assets {
		v := assetView{asset: a, HasSecret: a.Secret != "", Health: "offline"}
		v.Secret = ""
		if src := live[a.Kind+"\x00"+a.Name+"\x00"+identityFor(assetConfig(a, ""))]; src != nil {
			v.Connected, v.SourceID = true, src.Info.ID
			v.Health = "online"
			// A live version is authoritative; the stored value is only a hint
			// for assets that are currently offline.
			if src.version != "" {
				v.Version = src.version
			}
		} else if a.LastError != "" {
			v.Health = "error"
		}
		if a.Secret != "" && a.SecretChecked != "" && a.SecretChecked != fingerprint(s.password(a)) {
			v.SecretStale = true
		}
		out = append(out, v)
	}
	return out
}

// connect opens a runtime source for the asset and registers it with the hub.
// A failed attempt records the error but keeps the saved record intact.
func (s *assetService) connect(ctx context.Context, id, password string, keep bool) (*source, error) {
	i := s.find(id)
	if i < 0 {
		return nil, errors.New("资产不存在")
	}
	a := s.book.Assets[i]
	if password == "" {
		password = s.password(a)
	}
	start := time.Now()
	src, err := openSource(ctx, assetConfig(a, password))
	latency := float64(time.Since(start).Microseconds()) / 1000
	now := time.Now()
	fail := func(err error) (*source, error) {
		b := assetBook{Assets: slices.Clone(s.book.Assets), Groups: s.book.Groups}
		b.Assets[i].LastCheck = &now
		b.Assets[i].LastError = err.Error()
		b.Assets[i].LastLatencyMs = latency
		_ = s.save(b)
		return nil, err
	}
	if err != nil {
		return fail(err)
	}
	// A hub entry may already exist for this identity; replace it so stale
	// credentials do not linger after a password rotation.
	if old := s.h.findByIdentity(a.Kind, a.Name, src.identity); old != nil {
		_ = s.h.remove(old.Info.ID)
		src.Info.ID = old.Info.ID
	}
	if err = s.h.add(src); err != nil {
		src.close()
		return fail(err)
	}
	// A version probe is best effort: a restricted account may lack the
	// privilege to read it, which must not block an otherwise usable connection.
	src.version = probeVersion(ctx, src)
	b := assetBook{Assets: slices.Clone(s.book.Assets), Groups: s.book.Groups}
	b.Assets[i].LastCheck = &now
	b.Assets[i].LastError = ""
	b.Assets[i].LastLatencyMs = latency
	if src.version != "" {
		b.Assets[i].Version = src.version
	}
	if keep && password != "" {
		if sealed, encErr := s.vault.seal("db:"+a.ID, password); encErr == nil {
			b.Assets[i].Secret = sealed
			b.Assets[i].SecretChecked = fingerprint(password)
		}
	}
	b.Assets[i].UpdatedAt = now
	_ = s.save(b)
	return src, nil
}

// restore runs once at startup: every asset marked for auto-connect is opened
// again, so alerts, sync tasks, inspection schedules and backups rebind to the
// same identity without an operator touching the UI.
func (s *assetService) restoreAll(ctx context.Context) restoreReport {
	s.mu.Lock()
	snapshot := slices.Clone(s.book.Assets)
	s.mu.Unlock()
	report := restoreReport{At: time.Now()}
	for _, a := range snapshot {
		if !a.AutoConnect {
			report.Skipped++
			continue
		}
		report.Total++
		if a.Secret == "" && a.Kind != "redis" {
			report.Failed = append(report.Failed, restoreFailed{Asset: a.Name, Error: "未保存密码，需手动连接"})
			continue
		}
		s.mu.Lock()
		_, err := s.connect(ctx, a.ID, "", false)
		s.mu.Unlock()
		if err != nil {
			report.Failed = append(report.Failed, restoreFailed{Asset: a.Name, Error: err.Error()})
			continue
		}
		report.OK++
	}
	s.mu.Lock()
	report.Total = len(snapshot)
	s.restore = &report
	s.mu.Unlock()
	return report
}

// retry reconnects assets that are still offline. It backs a "reconnect all"
// action and is deliberately bounded so a broken asset cannot spin.
func (s *assetService) retryAll(ctx context.Context) restoreReport {
	s.mu.Lock()
	snapshot := slices.Clone(s.book.Assets)
	s.mu.Unlock()
	report := restoreReport{At: time.Now()}
	connected := map[string]bool{}
	for _, v := range s.views() {
		if v.Connected {
			connected[v.ID] = true
		}
	}
	for _, a := range snapshot {
		report.Total++
		if connected[a.ID] || a.Secret == "" {
			report.Skipped++
			continue
		}
		s.mu.Lock()
		_, err := s.connect(ctx, a.ID, "", false)
		s.mu.Unlock()
		if err != nil {
			report.Failed = append(report.Failed, restoreFailed{Asset: a.Name, Error: err.Error()})
			continue
		}
		report.OK++
	}
	s.mu.Lock()
	s.restore = &report
	s.mu.Unlock()
	return report
}

// checkMany probes several assets concurrently and reports per-asset results.
// Probing is read-only, so running it in parallel is safe and keeps a bulk
// check of a large inventory from taking minutes.
func (s *assetService) checkMany(ctx context.Context, ids []string) map[string]string {
	if len(ids) == 0 {
		s.mu.Lock()
		for _, a := range s.book.Assets {
			ids = append(ids, a.ID)
		}
		s.mu.Unlock()
	}
	if len(ids) > maxAssets {
		ids = ids[:maxAssets]
	}
	results := make(map[string]string, len(ids))
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 6)
	for _, id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
			defer cancel()
			s.mu.Lock()
			err := s.check(ctx, id, "")
			s.mu.Unlock()
			mu.Lock()
			if err != nil {
				results[id] = err.Error()
			} else {
				results[id] = ""
			}
			mu.Unlock()
		}(id)
	}
	wg.Wait()
	return results
}

// check probes an asset without registering it, so operators can validate a
// stored credential or an unreachable host from the asset list.
func (s *assetService) check(ctx context.Context, id, password string) error {
	i := s.find(id)
	if i < 0 {
		return errors.New("资产不存在")
	}
	a := s.book.Assets[i]
	if password == "" {
		password = s.password(a)
	}
	start := time.Now()
	src, err := openSource(ctx, assetConfig(a, password))
	latency := float64(time.Since(start).Microseconds()) / 1000
	version := ""
	if src != nil {
		version = probeVersion(ctx, src)
		src.close()
	}
	now := time.Now()
	b := assetBook{Assets: slices.Clone(s.book.Assets), Groups: s.book.Groups}
	b.Assets[i].LastCheck = &now
	b.Assets[i].LastLatencyMs = latency
	if err != nil {
		b.Assets[i].LastError = err.Error()
	} else {
		b.Assets[i].LastError = ""
		if version != "" {
			b.Assets[i].Version = version
		}
		if password != "" {
			if sealed, encErr := s.vault.seal("db:"+a.ID, password); encErr == nil {
				b.Assets[i].Secret = sealed
				b.Assets[i].SecretChecked = fingerprint(password)
			}
		}
	}
	_ = s.save(b)
	return err
}

// upsert creates or updates a saved asset. When the endpoint, account or TLS
// mode changes, the previous secret is dropped because it no longer applies.
func (s *assetService) upsert(in assetInput) (assetView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.upsertLocked(in)
}

// upsertLocked must be called with s.mu held. Import batches reuse it so the
// whole file is applied under one lock instead of re-entering itself.
func (s *assetService) upsertLocked(in assetInput) (assetView, error) {
	b := assetBook{Assets: slices.Clone(s.book.Assets), Groups: s.book.Groups}
	now := time.Now()
	in.Name = strings.TrimSpace(in.Name)
	in.Owner = strings.TrimSpace(in.Owner)
	in.Note = strings.TrimSpace(in.Note)
	in.Business = strings.TrimSpace(in.Business)
	in.Project = strings.TrimSpace(in.Project)
	if in.Name == "" || utf8.RuneCountInString(in.Name) > 48 {
		return assetView{}, errors.New("资产名称需为 1 至 48 个字符")
	}
	if !slices.Contains([]string{"mysql", "postgres", "redis"}, in.Kind) {
		return assetView{}, errors.New("请选择数据库引擎")
	}
	if !validEnvironment(in.Environment) {
		return assetView{}, errors.New("请选择环境分组")
	}
	in.Host = strings.TrimSpace(in.Host)
	if in.Host == "" || len(in.Host) > 253 || strings.ContainsAny(in.Host, "/\\@?#, \t\n\r%") ||
		(strings.Contains(in.Host, ":") && net.ParseIP(in.Host) == nil) || in.Port < 1 || in.Port > 65535 {
		return assetView{}, errors.New("请检查主机名和端口")
	}
	if in.Kind != "redis" && (in.User == "" || in.Database == "") {
		return assetView{}, errors.New("请输入用户名和数据库名")
	}
	if in.Environment == envProduction && in.Writable && !in.ConfirmWrite {
		return assetView{}, errors.New("生产环境默认只读，开启写入需要显式确认")
	}
	if in.Kind == "redis" {
		idx, convErr := strconv.Atoi(in.Database)
		if convErr != nil || idx < 0 {
			return assetView{}, errors.New("Redis DB 必须为非负整数")
		}
	}
	if utf8.RuneCountInString(in.Owner) > 48 {
		return assetView{}, errors.New("负责人最多 48 个字符")
	}
	if utf8.RuneCountInString(in.Business) > 48 || utf8.RuneCountInString(in.Project) > 48 {
		return assetView{}, errors.New("业务系统和所属项目各最多 48 个字符")
	}
	if utf8.RuneCountInString(in.Note) > 200 {
		return assetView{}, errors.New("备注最多 200 个字符")
	}
	tags, err := normalizeTags(in.Tags)
	if err != nil {
		return assetView{}, err
	}
	idx := s.find(in.ID)
	if idx < 0 {
		if len(b.Assets) >= maxAssets {
			return assetView{}, errors.New("最多保存 200 个数据库资产")
		}
		for _, a := range b.Assets {
			if strings.EqualFold(a.Name, in.Name) {
				return assetView{}, errors.New("资产名称已存在")
			}
		}
		b.Assets = append(b.Assets, asset{ID: rand.Text(), CreatedAt: now})
		idx = len(b.Assets) - 1
	} else {
		for j, a := range b.Assets {
			if j != idx && strings.EqualFold(a.Name, in.Name) {
				return assetView{}, errors.New("资产名称已存在")
			}
		}
	}
	a := &b.Assets[idx]
	before := assetConfig(*a, "")
	a.Name, a.Kind, a.Environment = in.Name, in.Kind, in.Environment
	a.Host, a.Port, a.User, a.Database = in.Host, in.Port, in.User, in.Database
	a.TLS, a.Writable = in.TLS, in.Writable
	a.Tags, a.Owner, a.Note = tags, in.Owner, in.Note
	a.Business, a.Project = in.Business, in.Project
	a.AutoConnect = in.AutoConnect
	a.UpdatedAt = now
	if assetConfig(*a, "") != before && a.Secret != "" {
		// Endpoint changed: the saved password is no longer trustworthy.
		a.Secret, a.SecretChecked = "", ""
	}
	if in.Password != "" {
		sealed, encErr := s.vault.seal("db:"+a.ID, in.Password)
		if encErr != nil {
			return assetView{}, encErr
		}
		a.Secret = sealed
		a.SecretChecked = fingerprint(in.Password)
	}
	if in.ClearSecret {
		a.Secret, a.SecretChecked = "", ""
	}
	if err = s.save(b); err != nil {
		return assetView{}, err
	}
	// Keep a live connection in sync when the operator edits a connected asset.
	if src := s.h.findByIdentity(a.Kind, a.Name, identityFor(before)); src != nil && before != assetConfig(*a, "") {
		_ = s.h.remove(src.Info.ID)
	}
	for _, v := range s.views() {
		if v.ID == a.ID {
			return v, nil
		}
	}
	return assetView{}, nil
}

func normalizeTags(in []string) ([]string, error) {
	out := make([]string, 0, len(in))
	for _, t := range in {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		if utf8.RuneCountInString(t) > maxTagRunes {
			return nil, fmt.Errorf("标签「%s」超过 %d 个字符", t, maxTagRunes)
		}
		if slices.ContainsFunc(out, func(x string) bool { return strings.EqualFold(x, t) }) {
			continue
		}
		out = append(out, t)
	}
	if len(out) > maxTags {
		return nil, fmt.Errorf("每个资产最多 %d 个标签", maxTags)
	}
	return out, nil
}

func (s *assetService) remove(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.find(id)
	if i < 0 {
		return errors.New("资产不存在")
	}
	a := s.book.Assets[i]
	if src := s.h.findByIdentity(a.Kind, a.Name, identityFor(assetConfig(a, ""))); src != nil {
		_ = s.h.remove(src.Info.ID)
	}
	b := assetBook{Assets: slices.Delete(slices.Clone(s.book.Assets), i, i+1), Groups: s.book.Groups}
	return s.save(b)
}

// bulk applies an environment, owner, tag set or auto-connect flag to several
// assets at once, which is the main reason imports are useful.
func (s *assetService) bulk(in bulkInput) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(in.IDs) == 0 {
		return 0, errors.New("请选择要修改的资产")
	}
	if in.Environment != "" && !validEnvironment(in.Environment) {
		return 0, errors.New("请选择有效的环境分组")
	}
	b := assetBook{Assets: slices.Clone(s.book.Assets), Groups: s.book.Groups}
	tags, err := normalizeTags(in.AddTags)
	if err != nil {
		return 0, err
	}
	now := time.Now()
	changed := 0
	for i := range b.Assets {
		if !slices.Contains(in.IDs, b.Assets[i].ID) {
			continue
		}
		if in.Environment != "" {
			b.Assets[i].Environment = in.Environment
		}
		if in.Owner != "" {
			b.Assets[i].Owner = strings.TrimSpace(in.Owner)
		}
		if len(tags) > 0 {
			merged := append([]string{}, b.Assets[i].Tags...)
			for _, t := range tags {
				if !slices.ContainsFunc(merged, func(x string) bool { return strings.EqualFold(x, t) }) {
					merged = append(merged, t)
				}
			}
			b.Assets[i].Tags = merged
		}
		if in.AutoConnect != nil {
			b.Assets[i].AutoConnect = *in.AutoConnect
		}
		b.Assets[i].UpdatedAt = now
		changed++
	}
	if changed == 0 {
		return 0, errors.New("未找到可修改的资产")
	}
	return changed, s.save(b)
}
