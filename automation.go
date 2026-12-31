package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

// Keep scheduling permission bound to a live session. After restart,
// reconnecting an identical asset makes it selectable but never enables it.
type automationJob struct {
	automationSpec
	ID         string     `json:"id"`
	SourceName string     `json:"sourceName"`
	TargetName string     `json:"targetName,omitempty"`
	Runs       []checkRun `json:"runs"`
}

// Only storedAutomation is sealed on disk. Keep the notification state out
// of automationJob, which is embedded in both public API views.
type automationNotice struct {
	Notified bool      `json:"notified"`
	RetryAt  time.Time `json:"retryAt,omitzero"`
}

type storedAutomation struct {
	automationJob
	SourceKey string
	TargetKey string
	Notice    *automationNotice `json:"notice,omitempty"`

	enabled bool
	next    *time.Time
	cancel  context.CancelFunc
}
type automationView struct {
	automationJob
	Connected bool       `json:"connected"`
	Enabled   bool       `json:"enabled"`
	Running   bool       `json:"running"`
	Next      *time.Time `json:"next,omitempty"`
}
type automationService struct {
	h       *hub
	disk    profileDisk
	bot     *dingTalkNotifier
	mu      sync.Mutex
	jobs    []*storedAutomation
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	active  int
	warning string
}

const automationDomain = "DataDeck automation v1"
const automationRetryDelay = 10 * time.Minute

var automationStoreError = errors.New("自动化任务文件无法读写，请检查状态目录、密钥和文件权限")

func newAutomation(h *hub, path string) (*automationService, error) {
	s := &automationService{h: h, bot: sharedBot(h), jobs: []*storedAutomation{}}
	if path != "" {
		s.disk = profileDisk{path: path + ".automation.json", keyPath: path + ".automation.key"}
		if err := s.load(); err != nil {
			return nil, err
		}
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.wg.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case now := <-ticker.C:
				s.tick(now)
				if h.changes != nil {
					h.changes.dispatch(s.ctx, now, &s.wg)
				}
			}
		}
	})
	return s, nil
}
func (s *automationService) stop() {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	s.wg.Wait()
}
func (s *automationService) load() error {
	st, err := os.Lstat(s.disk.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || s.disk.unlock(false) != nil {
		return automationStoreError
	}
	raw, err := os.ReadFile(s.disk.path)
	var env sealedProfiles
	if err != nil || json.Unmarshal(raw, &env) != nil || env.Version != 1 {
		return automationStoreError
	}
	body, err := s.disk.box.Open(nil, nil, env.Data, []byte(automationDomain))
	if err != nil || json.Unmarshal(body, &s.jobs) != nil || s.jobs == nil || len(s.jobs) > 100 {
		return automationStoreError
	}
	ids := map[string]bool{}
	for _, j := range s.jobs {
		if j == nil || !dingMessageID.MatchString(j.ID) || ids[j.ID] || len(j.Runs) > 30 {
			return automationStoreError
		}
		ids[j.ID] = true
		if j.Notice == nil {
			j.Notice = legacyAutomationNotice(j.Runs)
		}
	}
	return nil
}

// Legacy results are newest first. A failed recovery implies the original
// incident was delivered, even if the successful notice has aged out.
func legacyAutomationNotice(runs []checkRun) *automationNotice {
	for _, r := range runs {
		if r.Trigger != "scheduled" || (r.Status != "issue" && r.Status != "failed" && r.Status != "ok") {
			continue
		}
		switch r.Delivery {
		case "sent":
			return &automationNotice{Notified: r.Status != "ok"}
		case "failed":
			// Old durations exclude the notifier's five-second request timeout.
			end := r.Started.Add(time.Duration(min(max(r.Millis, 0), 60_000))*time.Millisecond + 5*time.Second)
			return &automationNotice{Notified: r.Status == "ok", RetryAt: end.Add(automationRetryDelay)}
		}
	}
	return &automationNotice{}
}

func (s *automationService) save(jobs []*storedAutomation) error {
	if s.disk.path != "" {
		if s.disk.unlock(true) != nil {
			return automationStoreError
		}
		plain, err := json.Marshal(jobs)
		if err != nil {
			return automationStoreError
		}
		env := sealedProfiles{Version: 1, Data: s.disk.box.Seal(nil, nil, plain, []byte(automationDomain))}
		if savePrivateJSON(s.disk.path, env) != nil {
			return automationStoreError
		}
	}
	s.jobs = jobs
	s.warning = ""
	return nil
}

func (s *automationService) match(key string) *source {
	if key == "" {
		return nil
	}
	s.h.mu.RLock()
	defer s.h.mu.RUnlock()
	for _, v := range s.h.sources {
		if historyKey(v) == key {
			return v
		}
	}
	return nil
}
func (s *automationService) view(j *storedAutomation, detail bool) automationView {
	a, b := s.match(j.SourceKey), s.match(j.TargetKey)
	job := j.automationJob
	if !detail {
		job.SQL = ""
	}
	job.Source, job.Target = "", ""
	if a != nil {
		job.Source = a.Info.ID
	}
	if b != nil {
		job.Target = b.Info.ID
	}
	connected := a != nil && (j.Kind != "compare" || b != nil)
	return automationView{job, connected, j.enabled && connected, j.cancel != nil, j.next}
}
func (s *automationService) index(id string) int {
	return slices.IndexFunc(s.jobs, func(j *storedAutomation) bool { return j.ID == id })
}

// Session IDs can change on reconnect. Compare the pinned identities and
// the actual check, independent of names, scheduling and notification toggles.
func (j *storedAutomation) sameCheck(other *storedAutomation) bool {
	if j.Kind != other.Kind || j.SourceKey != other.SourceKey || j.TargetKey != other.TargetKey {
		return false
	}
	switch j.Kind {
	case "sql":
		return strings.TrimSpace(j.SQL) == strings.TrimSpace(other.SQL) && j.Measure == other.Measure && j.Op == other.Op && j.Limit == other.Limit
	case "replication":
		return j.Role == other.Role && j.Minimum == other.Minimum && j.LagSeconds == other.LagSeconds && j.BacklogMiB == other.BacklogMiB
	case "compare":
		// Validation limits each side to 20 distinct tables.
		if len(j.Tables) != len(other.Tables) {
			return false
		}
		for _, table := range j.Tables {
			if !slices.Contains(other.Tables, table) {
				return false
			}
		}
		return true
	}
	return false
}

func (s *automationService) put(id string, v automationSpec) (string, error) {
	v.Name = strings.TrimSpace(v.Name)
	a, b := s.h.get(v.Source), s.h.get(v.Target)
	if err := v.validate(a, b); err != nil {
		return "", err
	}
	if v.Notify && s.bot == nil {
		return "", errors.New("未配置钉钉机器人")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.h.get(v.Source) != a || b != nil && s.h.get(v.Target) != b {
		return "", errors.New("连接已变化")
	}
	j := &storedAutomation{
		automationJob: automationJob{automationSpec: v, ID: id, SourceName: a.Info.Name, Runs: []checkRun{}},
		SourceKey:     historyKey(a),
		Notice:        &automationNotice{},
	}
	if b != nil {
		j.TargetName = b.Info.Name
		j.TargetKey = historyKey(b)
	}
	jobs := slices.Clone(s.jobs)
	if id == "" {
		if len(jobs) >= 100 {
			return "", errors.New("最多保存 100 个自动化任务")
		}
		j.ID = rand.Text()
		jobs = append([]*storedAutomation{j}, jobs...)
	} else {
		i := s.index(id)
		if i < 0 || jobs[i].enabled || jobs[i].cancel != nil {
			return "", errors.New("任务不存在或仍在运行，请先暂停")
		}
		// Editing still clears visible history, but a scheduling change must
		// not open a new incident or bypass delivery backoff.
		if j.sameCheck(jobs[i]) {
			j.Notice = jobs[i].Notice
		}
		jobs[i] = j
	}
	return j.ID, s.save(jobs)
}

func (s *automationService) action(id, action string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.index(id)
	if i < 0 || s.ctx.Err() != nil {
		return errors.New("任务不可用")
	}
	j := s.jobs[i]
	switch action {
	case "pause":
		j.enabled = false
		j.next = nil
		return nil
	case "cancel":
		if j.cancel == nil {
			return errors.New("没有正在运行的任务")
		}
		j.cancel()
		return nil
	}
	if j.cancel != nil || j.enabled && action != "run" {
		return errors.New("请先暂停计划并等待本轮结束")
	}
	if action == "delete" {
		return s.save(slices.Delete(slices.Clone(s.jobs), i, i+1))
	}
	a, b := s.match(j.SourceKey), s.match(j.TargetKey)
	if err := j.validate(a, b); err != nil {
		return err
	}
	if j.enabled && (j.Source != a.Info.ID || b != nil && j.Target != b.Info.ID) {
		return errors.New("连接已变化，请暂停后重新启用")
	}
	// The fingerprint can match a new session after a reconnect. Pin the
	// current IDs for both manual and scheduled cancellation on disconnect.
	j.Source = a.Info.ID
	if b != nil {
		j.Target = b.Info.ID
	}
	switch action {
	case "enable":
		if j.Notify && s.bot == nil {
			return errors.New("当前钉钉不可用，请检查配置")
		}
		next, err := j.Schedule.next(time.Now())
		if err != nil {
			return err
		}
		j.enabled = true
		j.next = &next
		return nil
	case "run":
		if s.active >= 4 {
			return errors.New("同时运行的任务已达 4 个，请稍后重试")
		}
		s.start(j, a, b, "manual")
		return nil
	default:
		return errors.New("无效操作")
	}
}
func (s *automationService) disconnect(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.Source == id || j.Target == id {
			j.enabled = false
			j.next = nil
			if j.cancel != nil {
				j.cancel()
			}
		}
	}
}

func (s *automationService) tick(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return
	}
	for _, j := range s.jobs {
		if !j.enabled {
			continue
		}
		a, b := s.h.get(j.Source), s.h.get(j.Target)
		if a == nil || historyKey(a) != j.SourceKey || j.Kind == "compare" && (b == nil || historyKey(b) != j.TargetKey) {
			j.enabled = false
			j.next = nil
			if j.cancel != nil {
				j.cancel()
			}
			continue
		}
		if j.cancel != nil || j.next == nil || now.Before(*j.next) || s.active >= 4 {
			continue
		}
		j.next = nil
		s.start(j, a, b, "scheduled")
	}
}
func (s *automationService) start(j *storedAutomation, a, b *source, trigger string) {
	ctx, cancel := context.WithTimeout(s.ctx, 60*time.Second)
	j.cancel = cancel
	s.active++
	v := j.automationSpec
	s.wg.Go(func() {
		defer cancel()
		r := runCheck(ctx, v, a, b, trigger)
		s.mu.Lock()
		defer s.mu.Unlock()
		if ctx.Err() == context.Canceled {
			r.Status = "cancelled"
			r.Summary = "执行已取消"
		}
		if s.ctx.Err() != nil {
			return
		}
		if j.enabled && trigger == "scheduled" && v.Notify && r.Status != "cancelled" && s.h.get(v.Source) == a && (b == nil || s.h.get(v.Target) == b) {
			s.notify(s.ctx, j, &r)
		}
		s.active--
		j.cancel = nil
		if j.enabled && trigger == "scheduled" {
			next, _ := j.Schedule.next(time.Now())
			j.next = &next
		}
		j.Runs = append([]checkRun{r}, j.Runs[:min(29, len(j.Runs))]...)
		if s.save(s.jobs) != nil {
			j.enabled = false
			j.next = nil
			s.warning = "执行记录写入失败，相关计划已暂停，请检查状态目录"
		}
	})
}

// Called with the mutex held. Do not hold it during a network request.
func (s *automationService) notify(ctx context.Context, j *storedAutomation, r *checkRun) {
	problem := r.Status != "ok"
	if problem == j.Notice.Notified {
		if problem {
			r.Delivery = "suppressed"
		}
		return
	}
	if time.Now().Before(j.Notice.RetryAt) {
		r.Delivery = "suppressed"
		return
	}
	label := map[string]string{"compare": "数据一致性", "replication": "复制监控", "sql": "SQL 检查"}[j.Kind]
	state := map[string]string{"ok": "恢复", "issue": "异常", "failed": "未完成"}[r.Status]
	msg := fmt.Sprintf("DataDeck 自动化%s\n任务 ID %s\n检查类型 %s\n时间 %s", state, j.ID, label, r.Started.Format(time.RFC3339))
	s.mu.Unlock()
	err := s.bot.send(ctx, msg)
	s.mu.Lock()
	if err != nil {
		r.Delivery = "failed"
		j.Notice.RetryAt = time.Now().Add(automationRetryDelay)
		return
	}
	r.Delivery = "sent"
	j.Notice.Notified = problem
	j.Notice.RetryAt = time.Time{}
}

func (s *automationService) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/automation", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		views := make([]automationView, 0, len(s.jobs))
		for _, j := range s.jobs {
			views = append(views, s.view(j, false))
		}
		warning := s.warning
		s.mu.Unlock()
		respond(w, 200, map[string]any{"jobs": views, "configured": s.bot != nil, "warning": warning, "serverTime": time.Now()})
	})
	mux.HandleFunc("GET /api/automation/{id}", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		i := s.index(r.PathValue("id"))
		if i < 0 {
			s.mu.Unlock()
			fail(w, 404, errors.New("任务不存在"))
			return
		}
		item := s.view(s.jobs[i], true)
		s.mu.Unlock()
		respond(w, 200, item)
	})
	save := func(w http.ResponseWriter, r *http.Request) {
		var in automationSpec
		if !decode(w, r, &in) {
			return
		}
		id, err := s.put(r.PathValue("id"), in)
		if err != nil {
			fail(w, 400, err)
			return
		}
		respond(w, 200, id)
	}
	mux.HandleFunc("POST /api/automation", save)
	mux.HandleFunc("PUT /api/automation/{id}", save)
	mux.HandleFunc("POST /api/automation/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		if !decode(w, r, &struct{}{}) {
			return
		}
		if err := s.action(r.PathValue("id"), r.PathValue("action")); err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, 200, true)
	})
}
