package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type schedule struct {
	Type    string `json:"type"`
	Minutes int    `json:"minutes,omitempty"`
	At      string `json:"at,omitempty"`
}

func (s schedule) next(now time.Time) (time.Time, error) {
	switch s.Type {
	case "manual":
		return time.Time{}, nil
	case "interval":
		if s.Minutes < 1 || s.Minutes > 10080 {
			return time.Time{}, errors.New("间隔需在 1 到 10080 分钟之间")
		}
		return now.Add(time.Duration(s.Minutes) * time.Minute), nil
	case "daily":
		t, err := time.Parse("15:04", s.At)
		if err != nil || t.Format("15:04") != s.At {
			return time.Time{}, errors.New("每天执行时间需为 HH:mm")
		}
		next := time.Date(now.Year(), now.Month(), now.Day(), t.Hour(), t.Minute(), 0, 0, now.Location())
		if !next.After(now) {
			next = next.AddDate(0, 0, 1)
		}
		return next, nil
	}
	return time.Time{}, errors.New("无效的调度类型")
}

type syncSafety struct {
	Attempt int    `json:"attempt"`
	ID      string `json:"id"`
}

type syncRecord struct {
	Safety            []syncSafety     `json:"safety,omitempty"`
	Uncertain         bool             `json:"uncertain,omitempty"`
	Review            *syncResolution  `json:"review,omitempty"`
	Started           time.Time        `json:"started"`
	Finished          time.Time        `json:"finished"`
	Trigger           string           `json:"trigger"`
	Status            string           `json:"status"`
	Error             string           `json:"error,omitempty"`
	Rows              int64            `json:"rows"`
	Details           []tableRun       `json:"details,omitempty"`
	Attempts          int              `json:"attempts"`
	Failures          []attemptFailure `json:"failures,omitempty"`
	DurationMs        int64            `json:"durationMs"`
	RowsPerSecond     float64          `json:"rowsPerSecond"`
	Notification      string           `json:"notification,omitempty"`
	NotificationError string           `json:"notificationError,omitempty"`
}
type jobData struct {
	syncSpec
	ID         string       `json:"id"`
	SourceName string       `json:"sourceName"`
	TargetName string       `json:"targetName"`
	Runs       []syncRecord `json:"runs"`
}
type syncJob struct {
	jobData
	SourceIdentity string            `json:"sourceIdentity"`
	TargetEndpoint string            `json:"targetEndpoint,omitempty"`
	TargetIdentity string            `json:"targetIdentity"`
	Signature      string            `json:"signature"`
	Positions      map[string]string `json:"positions"`
	// Authorizations are never restored from disk.
	next     time.Time
	running  *inFlight
	approval approval
	warning  string
}
type approval struct {
	token, action, src, dst string
	until                   time.Time
}
type jobView struct {
	Monitor *syncMonitor `json:"monitor,omitempty"`
	jobData
	Connected bool       `json:"connected"`
	Next      *time.Time `json:"next,omitempty"`
	Running   bool       `json:"running"`
	Current   string     `json:"current,omitempty"`
	Processed int64      `json:"processed"`
	Blocked   string     `json:"blocked,omitempty"`
	Warning   string     `json:"warning,omitempty"`
	Cursors   []string   `json:"cursors"`
}

type syncService struct {
	writes        []writeRecord
	pins          atomic.Pointer[map[string]bool]
	notifier      syncNotifier
	alertStatus   dingTalkStatus
	mu            sync.Mutex
	h             *hub
	path          string
	jobs          []*syncJob
	changeTickets map[string]changeTicket
	creating      *ddlRequest
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
}

func newSyncService(h *hub, path string) (*syncService, error) {
	notifier, issue := newSyncNotifier()
	s := &syncService{h: h, path: path, notifier: notifier, alertStatus: dingTalkStatus{Configured: notifier != nil, Error: issue}}
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		if err == nil {
			if err = json.Unmarshal(data, &s.jobs); err != nil {
				return nil, errors.New("同步任务文件损坏，未覆盖原记录")
			}
			for _, j := range s.jobs {
				if j == nil || j.ID == "" {
					return nil, errors.New("同步任务文件无效")
				}
				if err := j.normalizeRetry(); err != nil {
					j.MaxRetries, j.RetryDelay = 0, 10
					j.warning = "保存的重试配置无效，自动重试已关闭"
				}
				for i := range j.Runs {
					r := &j.Runs[i]
					if r.Notification == "pending" {
						r.Notification = "interrupted"
						r.NotificationError = "服务曾中断，告警投递结果未知，未重复发送"
					}
					if r.Attempts == 0 && (r.Status != "failed" || r.Finished.After(r.Started)) {
						r.Attempts = 1
					}
					if r.DurationMs == 0 && !r.Finished.IsZero() {
						r.setDuration()
					}
				}
				// Both in-memory sample DBs are regenerated on every launch.
				if j.Target == "sync_demo" {
					j.Positions = nil
				}
				if len(j.Runs) > 0 && j.Runs[0].Status == "running" {
					j.Runs[0].Status = "interrupted"
					j.Runs[0].Error = "服务曾中断，请核实目标数据后再运行"
				}
			}
		}
	}
	var err error
	if s.writes, err = loadWriteHistory(s.writePath(), false); err != nil {
		return nil, err
	}
	s.refreshPins()
	s.ctx, s.cancel = context.WithCancel(context.Background())
	h.jobs = s
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case t := <-ticker.C:
				s.tick(t)
			}
		}
	}()
	return s, nil
}
func (s *syncService) stop() {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	s.wg.Wait()
}

// Called with mu held. Write a new private file, then atomically replace the previous snapshot.
func (s *syncService) save() error {
	if err := savePrivateJSON(s.path, s.jobs); err != nil {
		return err
	}
	s.refreshPins()
	return nil
}

func savePrivateJSON(path string, value any) error {
	if path == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".sync-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(value)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
func (s *syncService) find(id string) (int, *syncJob) {
	for i, j := range s.jobs {
		if j.ID == id {
			return i, j
		}
	}
	return -1, nil
}

func (s *syncService) resolve(j *syncJob) (*source, *source) {
	s.h.mu.RLock()
	defer s.h.mu.RUnlock()
	var src, dst *source
	for _, c := range s.h.sources {
		if c.Info.Name == j.SourceName && c.identity == j.SourceIdentity {
			src = c
		}
		if c.Info.Name == j.TargetName && c.identity == j.TargetIdentity {
			dst = c
		}
	}
	return src, dst
}
func (s *syncService) list() []jobView {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listLocked()
}

func (s *syncService) listLocked() []jobView {
	out := make([]jobView, 0, len(s.jobs))
	for _, j := range s.jobs {
		a, b := s.resolve(j)
		v := jobView{jobData: j.jobData, Warning: j.warning, Connected: validSyncPair(a, b) == nil}
		v.Runs = slices.Clone(j.Runs)
		for i := range v.Runs {
			if v.Runs[i].needsReview() {
				v.Runs[i].Uncertain = true
			}
		}
		if a != nil {
			v.Source = a.Info.ID
		}
		if b != nil {
			v.Target = b.Info.ID
			if !j.needsReview() {
				if err := s.pendingWrite(b, j.Tables); err != nil {
					v.Blocked = err.Error()
				}
			}
		}
		if !j.next.IsZero() {
			n := j.next
			v.Next = &n
		}
		if j.running != nil {
			v.Running = true
			v.Current = j.running.progress.Table
			v.Processed = j.running.progress.Rows
			v.Monitor = j.running.snapshot(time.Now(), j.Runs[0])
		}
		for _, t := range j.Tables {
			v.Cursors = append(v.Cursors, j.Positions[tableKey(t.Namespace, t.Name)])
		}
		out = append(out, v)
	}
	return out
}

var errStore = errors.New("无法保存任务文件，请检查本地目录权限和空间")

func (s *syncService) put(ctx context.Context, id string, spec syncSpec) (string, error) {
	if err := spec.normalizeRetry(); err != nil {
		return "", err
	}
	spec.Name = strings.TrimSpace(spec.Name)
	if spec.Name == "" || len([]rune(spec.Name)) > 64 {
		return "", errors.New("任务名需为 1 至 64 个字符")
	}
	if _, err := spec.Schedule.next(time.Now()); err != nil {
		return "", err
	}
	a, b := s.h.get(spec.Source), s.h.get(spec.Target)
	_, signature, err := planSync(ctx, a, b, spec)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.h.get(spec.Source) != a || s.h.get(spec.Target) != b {
		return "", errors.New("连接已更改，请重新选择")
	}
	if spec.NotifyFailure && s.notifier == nil {
		_, old := s.find(id)
		if old == nil || !old.NotifyFailure {
			return "", errors.New("服务端未配置可用的钉钉机器人，请先检查告警设置")
		}
	}
	for _, j := range s.jobs {
		if j.ID != id && strings.EqualFold(j.Name, spec.Name) {
			return "", errors.New("任务名重复")
		}
	}
	j := &syncJob{jobData: jobData{ID: id, syncSpec: spec, SourceName: a.Info.Name, TargetName: b.Info.Name, Runs: []syncRecord{}}, SourceIdentity: a.identity, TargetIdentity: b.identity, TargetEndpoint: scheduleEndpoint(b), Signature: signature}
	before := slices.Clone(s.jobs)
	if id != "" {
		i, old := s.find(id)
		if old == nil {
			return "", errors.New("任务不存在")
		}
		if old.needsReview() {
			return "", errSyncReview
		}
		if old.running != nil || !old.next.IsZero() {
			return "", errors.New("请等待任务结束并暂停调度后再编辑")
		}
		if old.SourceIdentity != j.SourceIdentity || old.TargetIdentity != j.TargetIdentity || old.SourceName != j.SourceName || old.TargetName != j.TargetName || old.Signature != signature || old.Mode != spec.Mode {
			return "", errors.New("变更库表、字段或同步模式需要新建任务，避免误用旧游标")
		}
		j.Positions, j.Runs = old.Positions, old.Runs
		s.jobs[i] = j
	} else {
		j.ID = rand.Text()
		s.jobs = append([]*syncJob{j}, s.jobs...)
	}
	if s.save() != nil {
		s.jobs = before
		return "", errStore
	}
	return j.ID, nil
}

func (s *syncService) remove(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	i, j := s.find(id)
	if j == nil {
		return errors.New("任务不存在")
	}
	if j.needsReview() {
		return errSyncReview
	}
	if j.running != nil || !j.next.IsZero() {
		return errors.New("请先停止执行并暂停定时同步")
	}
	old := s.jobs
	s.jobs = slices.Delete(slices.Clone(old), i, i+1)
	if s.save() != nil {
		s.jobs = old
		return errStore
	}
	return nil
}
func (s *syncService) disconnect(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.creating != nil && (s.creating.Source == id || s.creating.Target == id) {
		return errors.New("正在写入或恢复，请稍后再断开")
	}
	var bound []*syncJob
	for _, j := range s.jobs {
		a, b := s.resolve(j)
		if a != nil && a.Info.ID == id || b != nil && b.Info.ID == id {
			if j.running != nil {
				return errors.New("有同步正在使用此连接，请先停止任务")
			}
			bound = append(bound, j)
		}
	}
	if b := s.h.backups; b != nil {
		if err := b.disconnect(id); err != nil {
			return err
		}
	} else if err := s.h.remove(id); err != nil {
		return err
	}
	for _, j := range bound {
		j.next = time.Time{}
		j.approval = approval{}
	}
	return nil
}

type syncConfirmation struct {
	Token   string `json:"token,omitempty"`
	Confirm string `json:"confirm,omitempty"`
}

func (s *syncService) action(id, action string, c syncConfirmation) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, j := s.find(id)
	if j == nil {
		return "", errors.New("任务不存在")
	}
	if (action == "run" || action == "enable") && j.needsReview() {
		return "", errSyncReview
	}
	switch action {
	case "pause":
		j.approval = approval{}
		j.next = time.Time{}
		return "", nil
	case "cancel":
		if j.running == nil {
			return "", errors.New("当前没有运行中的任务")
		}
		j.next = time.Time{}
		j.approval = approval{}
		j.running.cancel()
		return "", nil
	case "enable":
		if j.Schedule.Type == "manual" || !j.next.IsZero() {
			return "", errors.New("请先配置定时计划，或检查是否已经启用")
		}
	case "run":
	default:
		return "", errors.New("未知操作")
	}
	if j.running != nil {
		return "", errors.New("任务正在运行")
	}
	a, b := s.resolve(j)
	if err := validSyncPair(a, b); err != nil {
		return "", err
	}
	if err := s.pendingWrite(b, j.Tables); err != nil {
		j.approval = approval{}
		return "", err
	}
	if c.Token == "" {
		j.approval = approval{token: rand.Text(), action: action, src: a.Info.ID, dst: b.Info.ID, until: time.Now().Add(time.Minute)}
		return j.approval.token, nil
	}
	p := j.approval
	j.approval = approval{}
	if c.Token != p.token || c.Confirm != b.Info.Name || p.action != action || p.src != a.Info.ID || p.dst != b.Info.ID || !p.until.After(time.Now()) {
		return "", errors.New("确认已失效或目标库名称不匹配，请重新确认")
	}
	if action == "enable" {
		j.next, _ = j.Schedule.next(time.Now())
		return "", nil
	}
	return "", s.start(j, a, b, "manual")
}
func (s *syncService) tick(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return
	}
	for _, j := range s.jobs {
		if j.next.IsZero() || now.Before(j.next) || j.running != nil {
			continue
		}
		if j.needsReview() {
			j.next = time.Time{}
			continue
		}
		a, b := s.resolve(j)
		if validSyncPair(a, b) != nil {
			s.failSchedule(j, "连接不可用，调度已暂停")
			continue
		}
		if err := s.start(j, a, b, "scheduled"); err != nil {
			if !errors.Is(err, errBusy) {
				s.failSchedule(j, err.Error())
			}
		}
	}
}

var errBusy = errors.New("目标库正在同步、恢复或写入，请稍后再试")

// Caller holds s.mu.
func (s *syncService) targetBusy(b *source) bool {
	matches := func(t *source) bool { return t == b || t != nil && t.endpoint != "" && t.endpoint == b.endpoint }
	if s.creating != nil && matches(s.h.get(s.creating.Target)) {
		return true
	}
	for _, other := range s.jobs {
		if other.running != nil {
			_, target := s.resolve(other)
			if matches(target) {
				return true
			}
		}
	}
	return false
}

func (s *syncService) start(j *syncJob, a, b *source, trigger string) error {
	if s.ctx.Err() != nil {
		return errors.New("服务正在退出")
	}
	if j.needsReview() {
		return errSyncReview
	}
	if s.targetBusy(b) {
		return errBusy
	}
	if err := s.pendingWrite(b, j.Tables); err != nil {
		return err
	}
	j.TargetEndpoint = scheduleEndpoint(b)
	old := j.Runs
	j.Runs = append([]syncRecord{{Started: time.Now(), Trigger: trigger, Status: "running", Attempts: 1}}, old[:min(len(old), 29)]...)
	if s.save() != nil {
		j.Runs = old
		return errStore
	}
	j.warning = ""
	j.approval = approval{}
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Minute)
	j.running = &inFlight{cancel: cancel, progress: copyProgress{Stage: "preparing"}}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		s.executeSync(ctx, j, a, b)
	}()
	return nil
}
