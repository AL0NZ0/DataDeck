package main

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const profileLimit = 200

type profile struct {
	config
	ID            string `json:"id,omitempty"`
	Environment   string `json:"environment"`
	Business      string `json:"business"`
	Project       string `json:"project"`
	Owner         string `json:"owner"`
	Tags          string `json:"tags"`
	Note          string `json:"note"`
	Startup       bool   `json:"startup"`
	RestoreAlerts bool   `json:"restoreAlerts"`
}
type profileEdit struct {
	profile
	Forget  bool   `json:"forget"`
	Confirm string `json:"confirm"`
	Token   string `json:"token,omitempty"`
	Version string `json:"version,omitempty"`
	session string
}
type probeResult struct {
	At      time.Time `json:"at"`
	MS      float64   `json:"ms"`
	Version string    `json:"version,omitempty"`
	Error   string    `json:"error,omitempty"`
}
type profileSummary struct {
	profile
	Version     string       `json:"version"`
	HasPassword bool         `json:"hasPassword"`
	Check       *probeResult `json:"check,omitempty"`
	Busy        bool         `json:"busy"`
}
type profileRegistry struct {
	mu       sync.Mutex
	versions map[string]string
	reviews  map[string]profileReview
	disk     profileDisk
	records  []profile
	h        *hub
	checks   map[string]*probeResult
	running  map[string]bool
	slots    chan struct{}
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	open     func(context.Context, config) (*source, error)
}

func (p *profile) validate() error {
	if err := p.config.normalizeConfig(true); err != nil {
		return err
	}
	if !slices.Contains([]string{"prod", "stage", "test", "dev"}, p.Environment) {
		return errors.New("环境请选择生产、预发、测试或开发")
	}
	for _, f := range []*string{&p.Business, &p.Project, &p.Owner, &p.Note, &p.Tags} {
		*f = strings.TrimSpace(*f)
		limit := 64
		if f == &p.Note || f == &p.Tags {
			limit = 240
		}
		if utf8.RuneCountInString(*f) > limit || strings.ContainsRune(*f, 0) {
			return errors.New("业务、项目和负责人最多 64 字，标签、备注最多 240 字")
		}
	}
	if p.Startup && p.Password == "" {
		return errors.New("启动重连需要保存密码")
	}
	return nil
}

func duplicateProfile(records []profile, name, except string) bool {
	return slices.ContainsFunc(records, func(p profile) bool { return p.ID != except && strings.EqualFold(p.Name, name) })
}

func startProfiles(h *hub, state string) error {
	r := &profileRegistry{h: h, checks: map[string]*probeResult{}, running: map[string]bool{}, slots: make(chan struct{}, 4), open: openSource}
	r.versions = make(map[string]string)
	r.reviews = make(map[string]profileReview)
	if state != "" {
		r.disk = profileDisk{path: state + ".profiles.json", keyPath: state + ".profiles.key"}
	}
	records, err := r.disk.load()
	if err != nil {
		return err
	}
	for i, p := range records {
		r.versions[p.ID] = rand.Text()
		if protectedEndpoint(records, endpointKey(p.config)) {
			records[i].Writable = false
		}
	}
	r.records = records
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	h.profiles = r
	// Mark all startup work before publishing health. The HTTP server stays
	// responsive when a remote database is down.
	for _, p := range records {
		if p.Startup {
			r.running[p.ID] = true
		}
	}
	for _, p := range records {
		if p.Startup {
			r.wg.Go(func() { _, _ = r.probe(ctx, p, "", true) })
		}
	}
	return nil
}
func (r *profileRegistry) stop() { r.cancel(); r.wg.Wait() }

func (r *profileRegistry) index(id string) int {
	return slices.IndexFunc(r.records, func(p profile) bool { return p.ID == id })
}
func (r *profileRegistry) active(id string) *source {
	for _, i := range r.h.list() {
		if i.ProfileID == id {
			return r.h.get(i.ID)
		}
	}
	return nil
}

func (r *profileRegistry) summary(p profile) profileSummary {
	v := profileSummary{profile: p, Version: r.versions[p.ID], HasPassword: p.Password != "", Busy: r.running[p.ID], Check: r.checks[p.ID]}
	v.Password = ""
	return v
}
func (r *profileRegistry) list() []profileSummary {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]profileSummary, 0, len(r.records))
	for _, p := range r.records {
		out = append(out, r.summary(p))
	}
	return out
}

func protectedEndpoint(records []profile, key string) bool {
	return slices.ContainsFunc(records, func(p profile) bool { return p.Environment == "prod" && endpointKey(p.config) == key })
}
func (r *profileRegistry) addLocked(src *source) error {
	if src.Info.Writable && protectedEndpoint(r.records, src.endpoint) {
		return errors.New("目标已登记为生产资产，只允许只读连接")
	}
	return r.h.add(src)
}

// Temporary sessions cannot take the name of a saved connection.
func (r *profileRegistry) registerTemporary(src *source) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if duplicateProfile(r.records, src.Info.Name, "") {
		return errors.New("已有同名资产，请从数据源连接该资产")
	}
	return r.addLocked(src)
}
func (r *profileRegistry) conflict(next []profile, p profile) bool {
	if duplicateProfile(next, p.Name, p.ID) {
		return true
	}
	for _, i := range r.h.list() {
		if strings.EqualFold(i.Name, p.Name) && i.ProfileID != p.ID {
			return true
		}
	}
	return false
}

func (r *profileRegistry) commit(next []profile) error {
	for _, p := range next {
		if p.Writable && protectedEndpoint(next, endpointKey(p.config)) {
			return errors.New("生产资产及相同目标的连接必须只读")
		}
	}
	for _, i := range r.h.list() {
		if src := r.h.get(i.ID); src != nil && i.Writable && protectedEndpoint(next, src.endpoint) {
			return errors.New("此生产目标仍有可写连接，请先断开")
		}
	}
	if err := r.disk.write(next); err != nil {
		return err
	}
	versions := make(map[string]string, len(next))
	for _, p := range next {
		if i := r.index(p.ID); i >= 0 && r.records[i] == p {
			versions[p.ID] = r.versions[p.ID]
		} else {
			versions[p.ID] = rand.Text()
		}
	}
	r.records, r.versions = next, versions
	return nil
}

func (p profile) endpoint() config {
	c := p.config
	c.Password, c.Name, c.Writable = "", "", false
	return c
}

// An edit never swaps an in-use handle. Disconnecting through the normal
// source route first preserves sync/backup guards and closes affected tabs.
func (r *profileRegistry) edit(id string, in profileEdit) (profileSummary, error) {
	return r.saveProfile(id, in, nil)
}

func (r *profileRegistry) saveProfile(id string, in profileEdit, preview *profileImpact) (profileSummary, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var empty profileSummary
	p := in.profile
	p.ID = id
	next := slices.Clone(r.records)
	i := r.index(id)
	var old profile
	if id == "" {
		if len(next) >= profileLimit {
			return empty, errors.New("最多保存 200 个资产")
		}
		p.ID = rand.Text()
		i = len(next)
		next = append(next, profile{})
	} else {
		if i < 0 {
			return empty, errors.New("资产不存在")
		}
		if r.running[id] {
			return empty, errors.New("正在连接或检测，请稍后再编辑")
		}
		old = next[i]
	}
	p.Host = strings.TrimSpace(p.Host)
	if in.Forget {
		p.Password = ""
	} else if p.Password == "" && old.Password != "" {
		if old.endpoint() != p.endpoint() {
			return empty, errors.New("连接地址、引擎、库名、账号或 TLS 已变化，请重新输入密码或勾选清除密码")
		}
		p.Password = old.Password
	}
	if err := p.validate(); err != nil {
		return empty, err
	}
	if p.Environment == "prod" && p.Writable {
		return empty, errors.New("生产资产强制只读")
	}
	if r.conflict(next, p) {
		return empty, errors.New("已有同名资产或连接")
	}
	changed := old.config != p.config || old.Environment != p.Environment
	if changed && id != "" && r.active(id) != nil {
		return empty, errors.New("修改连接参数或环境前请先断开该连接")
	}
	next[i] = p
	if err := r.reviewAndCommit(old, p, next, in, preview); err != nil || preview != nil {
		return empty, err
	}
	if changed {
		delete(r.checks, id)
	}
	return r.summary(p), nil
}

func (r *profileRegistry) remove(id string) error {
	return r.removeProfile(id, profileEdit{}, nil)
}

func (r *profileRegistry) removeProfile(id string, in profileEdit, preview *profileImpact) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	i := r.index(id)
	if i < 0 {
		return errors.New("资产不存在")
	}
	if r.running[id] || r.active(id) != nil {
		return errors.New("请等待检测完成并断开连接后再删除")
	}
	if err := r.reviewAndCommit(r.records[i], profile{}, slices.Delete(slices.Clone(r.records), i, i+1), in, preview); err != nil || preview != nil {
		return err
	}
	delete(r.checks, id)
	return nil
}

func (r *profileRegistry) run(ctx context.Context, id, password string, connect bool) (info, error) {
	r.mu.Lock()
	i := r.index(id)
	if i < 0 || r.running[id] {
		r.mu.Unlock()
		return info{}, errors.New("资产不存在或正忙")
	}
	p := r.records[i]
	r.running[id] = true
	r.mu.Unlock()
	return r.probe(ctx, p, password, connect)
}

func (r *profileRegistry) probe(parent context.Context, p profile, once string, connect bool) (info, error) {
	var check *probeResult
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.running, p.ID)
		if check != nil {
			r.checks[p.ID] = check
		}
	}()
	select {
	case r.slots <- struct{}{}:
		defer func() { <-r.slots }()
	case <-parent.Done():
		return info{}, parent.Err()
	}
	if parent.Err() != nil {
		return info{}, parent.Err()
	}
	if connect && r.active(p.ID) != nil {
		return info{}, errors.New("资产已连接")
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	c := p.config
	if once != "" {
		c.Password = once
	}
	started := time.Now()
	src, err := r.open(ctx, c)
	check = &probeResult{At: time.Now(), MS: float64(time.Since(started).Microseconds()) / 1000}
	if err != nil {
		check.Error = err.Error()
		return info{}, err
	}
	check.Version = serverVersion(ctx, src)
	if !connect || parent.Err() != nil {
		src.close()
		return info{}, parent.Err()
	}
	src.Info.ProfileID, src.Info.Environment = p.ID, p.Environment
	r.mu.Lock()
	err = r.addLocked(src)
	r.mu.Unlock()
	if err != nil {
		src.close()
		check.Error = err.Error()
		return info{}, err
	}
	if r.h.alerts != nil {
		r.h.alerts.profileConnected(src, p.RestoreAlerts)
	}
	return src.Info, nil
}

func serverVersion(parent context.Context, src *source) string {
	ctx, cancel := context.WithTimeout(parent, 1500*time.Millisecond)
	defer cancel()
	var raw string
	switch src.Info.Kind {
	case "redis":
		data, err := src.cache.Info(ctx, "server").Result()
		if err != nil {
			return ""
		}
		for line := range strings.SplitSeq(data, "\n") {
			if v, ok := strings.CutPrefix(line, "redis_version:"); ok {
				raw = v
				break
			}
		}
	case "mysql", "postgres", "clickhouse":
		query := "SELECT VERSION()"
		if src.Info.Kind == "postgres" {
			query = "SHOW server_version"
		}
		if src.db.QueryRowContext(ctx, query).Scan(&raw) != nil {
			return ""
		}
	case "doris":
		// Doris answers SELECT VERSION() with the MySQL compatibility version.
		// The build comes from @@version_comment ("Doris version doris-...").
		var comment string
		if src.db.QueryRowContext(ctx, "SELECT @@version_comment").Scan(&comment) != nil {
			return ""
		}
		if fields := strings.Fields(comment); len(fields) > 0 {
			raw = strings.TrimPrefix(fields[len(fields)-1], "doris-")
		}
	case "kafka":
		return ""
	case "elasticsearch":
		info, err := src.es.info(ctx)
		if err != nil {
			return ""
		}
		raw = info.Version.Number
	case "mongodb":
		raw, _ = src.mongoVersion(ctx)
	case "rabbitmq":
		raw, _ = src.rabbitVersion(ctx)
	case "rocketmq":
		raw, _ = src.rocketVersion(ctx)
	}
	version, _, _ := strings.Cut(strings.TrimSpace(raw), " ")
	if len(version) > 64 || strings.ContainsAny(version, "\t\n\r") {
		return ""
	}
	return version
}
