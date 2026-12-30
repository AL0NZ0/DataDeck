package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

var errChangeUnknown = errors.New("提交状态未知，请核对目标数据，禁止重复执行")
var errChangeState = errors.New("工单审计文件不可用，请检查状态目录并核对目标数据")
var errChangeStatus = errors.New("工单已过期、状态已变化或无法执行此操作，请刷新")

type changeEvent struct {
	At      time.Time `json:"at"`
	Status  string    `json:"status"`
	Actor   string    `json:"actor"`
	Note    string    `json:"note"`
	Outcome string    `json:"outcome,omitempty"`
}
type changeOrder struct {
	RunAt *time.Time `json:"runAt,omitempty"`
	changeRisk
	ID             string        `json:"id"`
	Name           string        `json:"name"`
	Kind           string        `json:"kind"`
	Environment    string        `json:"environment"`
	Status         string        `json:"status"`
	Expires        time.Time     `json:"expires"`
	Events         []changeEvent `json:"events"`
	RollbackSafety string        `json:"rollbackSafety,omitempty"`
	Backup         string        `json:"backup,omitempty"`
	Affected       int64         `json:"affected"`
}
type changeRecord struct {
	changeOrder
	Identity       string
	After          [32]byte
	Source         string
	TargetEndpoint string    `json:"targetEndpoint,omitempty"`
	Target         selection `json:"writeTarget,omitzero"`
	// Approval and execution are confined to the original live connection.
	// SQL and rollback authorizations never persist across a restart.
	statement, digest, token string
	rollback                 restoreTicket
	dispatching              bool
}
type changeService struct {
	h                 *hub
	path, approvalKey string
	mu                sync.Mutex
	records           []changeRecord
}
type changeRequest struct {
	RunAt     *time.Time `json:"runAt,omitempty"`
	scheduled bool
	Source    string `json:"source"`
	SQL       string `json:"sql"`
	Digest    string `json:"digest"`
	Actor     string `json:"actor"`
	Note      string `json:"note"`
	Action    string `json:"action"`
	Confirm   string `json:"confirm"`
	Key       string `json:"key"`
	Token     string `json:"token"`
}

func (r *changeRecord) mark(status, actor, note string) {
	r.Status = status
	r.Events = append(slices.Clone(r.Events), changeEvent{At: time.Now(), Status: status, Actor: actor, Note: note})
	if status != "pending" && status != "approved" && status != "scheduled" && status != "running" {
		r.statement, r.digest = "", ""
	}
	r.token = ""
}

func newChanges(h *hub, path string) (*changeService, error) {
	s := &changeService{h: h, path: path, approvalKey: os.Getenv("DATADECK_CHANGE_APPROVAL_KEY"), records: []changeRecord{}}
	if path == "" {
		return s, nil
	}
	st, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return s, nil
	}
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nil, errChangeState
	}
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, &s.records) != nil || s.records == nil {
		return nil, errChangeState
	}
	changed := false
	for i := range s.records {
		r := &s.records[i]
		if r.ID == "" || len(r.Events) == 0 {
			return nil, errChangeState
		}
		switch r.Status {
		case "pending", "approved", "scheduled":
			r.mark("expired", "系统", "服务重启，授权失效")
			changed = true
		case "running", "restoring":
			r.mark("unknown", "系统", errChangeUnknown.Error())
			changed = true
		}
	}
	if changed && savePrivateJSON(path, s.records) != nil {
		return nil, errChangeState
	}
	return s, nil
}

// Hold mu. Persist before publishing an authorization or touching a target.
func (s *changeService) save(r changeRecord) error {
	next := slices.Clone(s.records)
	i := slices.IndexFunc(next, func(v changeRecord) bool { return v.ID == r.ID })
	if i < 0 {
		if len(next) >= 500 {
			last := len(next) - 1
			now := time.Now()
			for last >= 0 && (next[last].awaitingExecution() || next[last].previewActive(now) || slices.Contains([]string{"running", "restoring", "unknown"}, next[last].Status)) {
				last--
			}
			if last < 0 {
				return errors.New("活动工单数量已达上限")
			}
			next = slices.Delete(next, last, last+1)
		}
		next = append([]changeRecord{r}, next...)
	} else {
		next[i] = r
	}
	if savePrivateJSON(s.path, next) != nil {
		return errChangeState
	}
	s.records = next
	return nil
}
func (s *changeService) expire() error {
	for _, r := range s.records {
		if r.awaitingExecution() && (!time.Now().Before(r.Expires) || s.h.get(r.Source) == nil || !s.h.team.validSigners(r.Events)) {
			r.mark("expired", "系统", "授权已过期、连接已断开或参与账号权限已变化")
			if err := s.save(r); err != nil {
				return err
			}
		}
	}
	return nil
}
func (s *changeService) find(id string) (changeRecord, error) {
	if err := s.expire(); err != nil {
		return changeRecord{}, err
	}
	for _, r := range s.records {
		if r.ID == id {
			return r, nil
		}
	}
	return changeRecord{}, errChangeStatus
}
func (s *changeService) submit(ctx context.Context, in changeRequest) (any, error) {
	src := s.h.get(in.Source)
	a, err := assessChange(ctx, src, in.SQL)
	if err != nil {
		return nil, err
	}
	if in.Digest != a.digest || s.h.get(in.Source) != src {
		return nil, changedTarget
	}
	if in.Note == "" {
		return nil, errors.New("请填写变更原因")
	}
	r := changeRecord{changeOrder: changeOrder{changeRisk: a.changeRisk, ID: rand.Text(), Kind: src.Info.Kind, Name: src.Info.Name, Environment: src.Info.Environment, Expires: time.Now().Add(30 * time.Minute)}, Identity: historyKey(src), Source: src.Info.ID, digest: a.digest, statement: in.SQL}
	r.TargetEndpoint, r.Target = scheduleEndpoint(src), a.plan.target
	r.mark("pending", in.Actor, in.Note)
	jobs := s.h.jobs
	jobs.mu.Lock()
	defer jobs.mu.Unlock()
	if s.h.get(in.Source) != src {
		return nil, changedTarget
	}
	if err := jobs.pendingWrite(src, r.writeTargets()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err = s.expire(); err != nil {
		return nil, err
	}
	for _, v := range s.records {
		if v.digest == r.digest {
			return nil, errors.New("相同变更已有活动工单")
		}
	}
	return r.changeOrder, s.save(r)
}

func (s *changeService) review(id string, in changeRequest) (any, error) {
	if in.Action == "approve" || in.Action == "schedule" {
		jobs := s.h.jobs
		jobs.mu.Lock()
		defer jobs.mu.Unlock()
		s.mu.Lock()
		order, err := s.find(id)
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
		dst := s.h.get(order.Source)
		if dst == nil {
			return nil, errChangeStatus
		}
		if err := jobs.pendingWrite(dst, order.writeTargets()); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.find(id)
	if err != nil {
		return nil, err
	}
	switch in.Action {
	case "schedule":
		src := s.h.get(in.Source)
		if r.Status != "approved" || r.Source != in.Source || !eligibleChange(src) || r.Identity != historyKey(src) || in.Confirm != r.Name {
			return nil, errChangeStatus
		}
		if in.RunAt == nil || !in.RunAt.After(time.Now()) || !in.RunAt.Before(r.Expires) {
			return nil, errors.New("请选择当前时间之后、工单失效之前的执行时间")
		}
		r.RunAt = in.RunAt
		r.mark("scheduled", in.Actor, "预约单次执行 "+in.RunAt.Local().Format(time.DateTime))
	case "cancel":
		if r.Status != "pending" && r.Status != "approved" && r.Status != "scheduled" {
			return nil, errChangeStatus
		}
		r.mark("cancelled", in.Actor, in.Note)
	case "approve", "reject":
		if r.Status != "pending" {
			return nil, errChangeStatus
		}
		if s.approvalKey != "" && subtle.ConstantTimeCompare([]byte(in.Key), []byte(s.approvalKey)) != 1 {
			return nil, errors.New("审批口令不正确")
		}
		if team := s.h.team; team != nil && team.personal {
			if in.Actor != "admin" {
				return nil, teamDenied
			}
			if s.approvalKey == "" {
				if err := team.recheck(in.Key); err != nil {
					return nil, err
				}
			}
		} else if strings.EqualFold(in.Actor, r.Events[0].Actor) {
			return nil, errors.New("申请人与复核人不能同名")
		}
		if in.Note == "" {
			return nil, errors.New("请填写审批意见")
		}
		if in.Action == "approve" {
			r.mark("approved", in.Actor, in.Note)
		} else {
			r.mark("rejected", in.Actor, in.Note)
		}
	default:
		return nil, errChangeStatus
	}
	return r.changeOrder, s.save(r)
}

// Reserve the archive before reading it. Revocation or a newer preview
// cancels this reservation, even if manual review finishes while we read.
func (s *changeService) beginPreview(id string, src *source, token string) (changeRecord, backupEntry, error) {
	jobs, b := s.h.jobs, s.h.backups
	jobs.mu.Lock()
	defer jobs.mu.Unlock()
	s.mu.Lock()
	r, err := s.find(id)
	s.mu.Unlock()
	if err != nil {
		return r, backupEntry{}, err
	}
	if r.Status != "success" || r.Backup == "" {
		return r, backupEntry{}, errChangeStatus
	}
	if !eligibleChange(src) || historyKey(src) != r.Identity || s.h.get(src.Info.ID) != src {
		return r, backupEntry{}, changedTarget
	}
	if err := jobs.pendingWrite(src, r.writeTargets()); err != nil {
		return r, backupEntry{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	_, e := b.entry(r.Backup)
	if err := validRestore(e, src); err != nil {
		return r, e, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.records {
		v := &s.records[i]
		if v.ID == id && v.Status == "success" && v.Backup == e.ID {
			v.token = token
			v.rollback = restoreTicket{id: e.ID, req: restoreRequest{Target: src.Info.ID}}
			return *v, e, nil
		}
	}
	return r, e, errChangeStatus
}

func (s *changeService) prepareRollback(ctx context.Context, id string, in changeRequest) (any, error) {
	src := s.h.get(in.Source)
	token := rand.Text()
	r, e, err := s.beginPreview(id, src, token)
	if err != nil {
		return nil, err
	}
	issued := false
	defer func() {
		if issued {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		for i := range s.records {
			if v := &s.records[i]; v.ID == id && v.token == token {
				v.token, v.rollback = "", restoreTicket{}
			}
		}
	}()
	b := s.h.backups
	f, _, m, err := openArchive(ctx, b.path(e.ID), e)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	plan, digest, err := planRestore(ctx, src, e, m, r.rollback.req, nil)
	if err != nil {
		return nil, errors.New("无法验证恢复范围，请检查备份和目标表")
	}
	if len(plan.Tables) != 1 || !plan.Tables[0].Existing || plan.Tables[0].oldSum != r.After {
		return nil, errors.New("变更后目标表已有其他写入或结构变化，拒绝覆盖")
	}
	if err = checkChangeReferences(ctx, src.db, src.Info.Kind, m.Tables[0].Table); err != nil {
		return nil, err
	}
	if !sameShape(plan.Tables[0].shape, m.Tables[0].Shape) {
		return nil, changedTarget
	}
	jobs := s.h.jobs
	jobs.mu.Lock()
	defer jobs.mu.Unlock()
	if s.h.get(in.Source) != src {
		return nil, changedTarget
	}
	if err := jobs.pendingWrite(src, r.writeTargets()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.records {
		v := &s.records[i]
		if v.ID == id && v.Status == "success" && v.token == token {
			plan.Token, plan.Expires = token, time.Now().Add(5*time.Minute)
			v.rollback.digest, v.rollback.expires = digest, plan.Expires
			issued = true
			return plan, nil
		}
	}
	return nil, errChangeStatus
}

func (s *changeService) claim(id string, in changeRequest, src *source) (changeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.find(id)
	if err != nil {
		return r, err
	}
	if !eligibleChange(src) || r.Identity != historyKey(src) || in.Confirm != r.Name {
		return r, errors.New("目标不匹配或无写入权限，请核对完整连接名")
	}
	if in.Action == "execute" {
		expected := "approved"
		if in.scheduled {
			expected = "scheduled"
			if !r.dispatching || r.RunAt == nil || time.Now().Before(*r.RunAt) || time.Since(*r.RunAt) > 30*time.Second {
				return r, errChangeStatus
			}
		}
		if r.Status != expected || r.Source != src.Info.ID {
			return r, errChangeStatus
		}
		if directChangeKind(src.Info.Kind) {
			r.mark("running", in.Actor, "开始验证数据并执行变更（无事务与自动备份）")
		} else {
			r.mark("running", in.Actor, "开始验证数据并生成保护备份")
		}
	} else {
		if r.Status != "success" || in.Token == "" || r.token != in.Token || r.rollback.req.Target != src.Info.ID || !r.rollback.expires.After(time.Now()) {
			return r, errChangeStatus
		}
		r.mark("restoring", in.Actor, "已确认按变更前备份恢复整表")
	}
	return r, s.save(r)
}
func (s *changeService) execute(ctx context.Context, id string, in changeRequest) (any, error) {
	src := s.h.get(in.Source)
	if !eligibleChange(src) {
		return nil, readOnlyChange
	}
	direct := directChangeKind(src.Info.Kind)
	if in.Action == "rollback" && direct {
		return nil, errChangeStatus
	}
	// Read the immutable scope before taking the shared write lock. claim()
	// rechecks the current state and authorization under the order lock.
	s.mu.Lock()
	order, err := s.find(id)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if err := s.h.jobs.reserveWrite(src, order.writeTargets()...); err != nil {
		return nil, err
	}
	defer s.h.jobs.releaseChange()
	r, err := s.claim(id, in, src)
	if err != nil {
		return nil, err
	}
	rollback := in.Action == "rollback"
	b := s.h.backups
	if direct {
		err = s.apply(ctx, &r, src)
	} else {
		op := "protect"
		if rollback {
			op = "restore"
		}
		b.mu.Lock()
		err = b.reserve(backupOperation{Kind: op, SourceName: r.Name, sourceID: src.Info.ID})
		b.mu.Unlock()
		if err == nil {
			if rollback {
				b.mu.Lock()
				_, e := b.entry(r.Backup)
				b.mu.Unlock()
				if err = validRestore(e, src); err == nil {
					if _, err = b.restoreArchive(ctx, src, e, r.rollback, func(_ []selection, safetyID string) error {
						if safetyID == "" {
							return errArchive
						}
						r.RollbackSafety = safetyID
						s.mu.Lock()
						defer s.mu.Unlock()
						return s.save(r)
					}); err != nil {
						if errors.Is(err, errRestoreUnknown) {
							err = errChangeUnknown
						} else {
							err = errors.New("恢复未完成，请检查备份和当前数据")
						}
					}
				}
			} else {
				err = s.apply(ctx, &r, src)
			}
			b.finish("变更工单保护操作完成", err)
		}
	}
	switch {
	case errors.Is(err, errChangeUnknown):
		r.mark("unknown", in.Actor, err.Error())
	case err != nil && rollback:
		r.mark("success", in.Actor, "回滚失败，"+err.Error())
	case err != nil:
		r.mark("failed", in.Actor, err.Error())
	case rollback:
		r.mark("rolledback", in.Actor, "已恢复变更前的表数据并回读校验")
	default:
		if direct {
			r.mark("success", in.Actor, fmt.Sprintf("变更已执行，回读校验通过，预计影响 %d 行（无事务与自动备份）", r.Affected))
		} else {
			r.mark("success", in.Actor, fmt.Sprintf("事务已提交，实际影响 %d 行", r.Affected))
		}
	}
	if failure := s.finishOrder(r); failure != nil {
		return nil, failure
	}
	return r.changeOrder, err
}
func (s *changeService) apply(ctx context.Context, r *changeRecord, src *source) error {
	a, err := assessChange(ctx, src, r.statement)
	if err != nil || a.digest != r.digest {
		return changedTarget
	}
	if directChangeKind(src.Info.Kind) {
		if time.Now().After(r.Expires) {
			return changedTarget
		}
		r.Affected, err = a.applyDirect(ctx, src)
		return err
	}
	b := s.h.backups
	e, err := b.capture(ctx, src, backupRequest{Source: src.Info.ID, Scope: "selected", Tables: []selection{a.plan.target}}, "safety", "")
	if err != nil {
		return errors.New("变更前备份失败，已停止写入")
	}
	r.Backup = e.ID
	s.mu.Lock()
	err = s.save(*r)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	file, _, m, err := openArchive(ctx, b.path(e.ID), e)
	if err != nil {
		return errArchive
	}
	defer file.Close()
	if len(m.Tables) != 1 || !sameShape(m.Tables[0].Shape, a.shape) || m.Tables[0].Sum != a.sum || m.Tables[0].Rows != a.Rows || time.Now().After(r.Expires) {
		return changedTarget
	}
	r.Affected, r.After, err = a.apply(ctx, src)
	return err
}

func (s *changeService) routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/changes/{id}/review", s.reviewResultHTTP)
	mux.HandleFunc("GET /api/changes", func(w http.ResponseWriter, req *http.Request) {
		s.mu.Lock()
		err := s.expire()
		// Legacy orders may have only a display name. Report the actual
		// guard scope without disclosing the private endpoint or identity.
		type listedOrder struct {
			changeOrder
			WholeDatabase bool `json:"wholeDatabase,omitempty"`
		}
		list := make([]listedOrder, 0, len(s.records))
		for _, r := range s.records {
			list = append(list, listedOrder{r.changeOrder, r.Status == "unknown" && r.Target.Name == ""})
		}
		s.mu.Unlock()
		if err != nil {
			fail(w, 500, err)
			return
		}
		respond(w, 200, map[string]any{"orders": list, "keyRequired": s.approvalKey != "", "personal": s.h.team != nil && s.h.team.personal})
	})
	mux.HandleFunc("GET /api/changes/{id}", func(w http.ResponseWriter, req *http.Request) {
		s.mu.Lock()
		r, err := s.find(req.PathValue("id"))
		s.mu.Unlock()
		if err != nil {
			fail(w, 404, err)
			return
		}
		text := ""
		if r.Status == "pending" || r.Status == "approved" || r.Status == "scheduled" {
			text = r.statement
		}
		respond(w, 200, map[string]any{"order": r.changeOrder, "sql": text})
	})
	mux.HandleFunc("POST /api/changes/preview", func(w http.ResponseWriter, req *http.Request) {
		var in changeRequest
		if !decode(w, req, &in) {
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 15*time.Second)
		defer cancel()
		a, err := assessChange(ctx, s.h.get(in.Source), in.SQL)
		if err != nil {
			fail(w, 400, err)
			return
		}
		respond(w, 200, struct {
			changeRisk
			Digest string `json:"digest"`
		}{a.changeRisk, a.digest})
	})
	post := func(w http.ResponseWriter, req *http.Request) {
		var in changeRequest
		if !decode(w, req, &in) {
			return
		}
		if u := teamIdentity(req); u.Name != "" {
			in.Actor = u.Name
		}
		in.Actor = strings.TrimSpace(in.Actor)
		in.Note = strings.TrimSpace(in.Note)
		if (in.Actor == "" && in.Action != "rollbackPreview") || utf8.RuneCountInString(in.Actor) > 40 || utf8.RuneCountInString(in.Note) > 240 || strings.ContainsAny(in.Actor+in.Note, "\x00\r\n") {
			fail(w, 400, errors.New("请填写署名，限 40 字，说明限单行 240 字"))
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 60*time.Second)
		defer cancel()
		id := req.PathValue("id")
		if dingMessageID.MatchString(id) && slices.Contains([]string{"approve", "reject", "cancel", "rollbackPreview", "execute", "schedule", "rollback"}, in.Action) {
			teamTarget(req, in.Action+" · "+id)
		}
		var out any
		var err error
		switch {
		case id == "":
			out, err = s.submit(ctx, in)
		case in.Action == "rollbackPreview":
			out, err = s.prepareRollback(ctx, id, in)
		case in.Action == "execute" || in.Action == "rollback":
			out, err = s.execute(ctx, id, in)
		default:
			out, err = s.review(id, in)
		}
		if err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, 200, out)
	}
	mux.HandleFunc("POST /api/changes", post)
	mux.HandleFunc("POST /api/changes/{id}", post)
}
