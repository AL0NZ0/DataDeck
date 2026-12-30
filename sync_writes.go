package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"
)

var errWriteUnknown = errors.New("写入结果待核实，请在数据同步中核对目标结构与数据后登记结论")

func (s *syncService) writePath() string {
	if s.path == "" {
		return ""
	}
	return s.path + ".writes.json"
}

// Caller holds jobs.mu. Failed persistence must never release a safety copy.
func (s *syncService) saveWrites(next []writeRecord) error {
	saved, err := saveWriteHistory(s.writePath(), next)
	if err != nil {
		return err
	}
	s.writes = saved
	s.refreshPins()
	return nil
}

func (s *syncService) beginWrite(r writeRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !r.valid(false) {
		return errWriteHistory
	}
	return s.saveWrites(append([]writeRecord{r}, s.writes...))
}

func (s *syncService) finishWrite(id string, confirmed int, result error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := slices.IndexFunc(s.writes, func(r writeRecord) bool { return r.ID == id && r.Status == "running" })
	if i < 0 {
		return errWriteUnknown
	}
	next := slices.Clone(s.writes)
	r := &next[i]
	now := time.Now()
	r.Finished = &now
	switch {
	case result == nil:
		r.Status, r.Message = "success", "写入已确认。"
	case errors.Is(result, errWriteUnknown):
		r.unknown("写入或回滚未获确认，请核对目标表结构、行数据和备份。")
		if r.Kind == "create" && confirmed > 0 {
			r.Message = fmt.Sprintf("已确认前 %d 张表创建成功，后续建表未获确认。请按列表顺序核对整批目标表。", confirmed)
		}
	default:
		r.Status, r.Message = "failed", "写入未开始或事务已回滚。"
	}
	if s.saveWrites(next) != nil {
		s.writes[i].unknown("终态保存失败，请检查本地存储并核对目标表。")
		return errors.Join(errWriteHistory, errWriteUnknown)
	}
	return result
}

// The caller has claimed a one-use ticket and revalidated its digest. Record
// only the destination scope and identities, never the SQL, values or ticket.
func (s *syncService) trackedWrite(ctx context.Context, a, b *source, kind string, tables []selection, apply func() (int, error)) (n int, err error) {
	actor := "system"
	request, _ := ctx.Value(teamContextKey{}).(*teamRequest)
	if request != nil && request.user.Name != "" {
		actor = request.user.Name
	}
	r := writeRecord{writeView: writeView{
		ID: rand.Text(), Version: rand.Text(), Kind: kind, SourceName: a.Info.Name, TargetName: b.Info.Name,
		Actor: actor, Tables: slices.Clone(tables), Started: time.Now(), Status: "running",
	}, Endpoint: scheduleEndpoint(b)}
	bind := func(id string) error {
		r.SafetyID = id
		return s.beginWrite(r)
	}
	if kind == "create" {
		err = bind("")
	} else {
		err = s.h.backups.protect(ctx, b, tables, bind)
	}
	if err != nil {
		return 0, err
	}
	if request != nil {
		request.target = "write " + kind + " · " + r.ID
	}
	// A panic must leave the record pending even if HTTP recovers it.
	complete := false
	defer func() {
		if !complete {
			err = errWriteUnknown
		}
		err = s.finishWrite(r.ID, n, err)
	}()
	n, err = apply()
	complete = true
	return
}

type writeBeginner interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

func writeTransaction(ctx context.Context, db writeBeginner, apply func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return errors.New("无法开启目标写入事务")
	}
	defer tx.Rollback()
	if err = apply(tx); err != nil {
		// ErrTxDone after cancellation is not a rollback acknowledgement.
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			return errWriteUnknown
		}
		return err
	}
	if tx.Commit() != nil {
		return errWriteUnknown
	}
	return nil
}

func (s *syncService) reviewWriteHTTP(w http.ResponseWriter, req *http.Request) {
	u := teamIdentity(req)
	if u.Name == "" || u.Role != "admin" {
		fail(w, 403, teamDenied)
		return
	}
	var in writeReviewInput
	if !decode(w, req, &in) {
		return
	}
	if !validWriteReview(in.Outcome, in.Note) {
		fail(w, 400, errors.New("请选择结论并填写 1 至 200 字单行核实依据"))
		return
	}
	id := req.PathValue("id")
	s.mu.Lock()
	next, err := reviewWrite(s.writes, id, u.Name, in)
	if err == nil {
		s.pauseConflicts()
		err = s.saveWrites(next)
	}
	s.mu.Unlock()
	if err != nil {
		status := 409
		if errors.Is(err, errWriteHistory) {
			status = 503
		}
		fail(w, status, err)
		return
	}
	teamTarget(req, "write review "+in.Outcome+" · "+id)
	respond(w, 200, true)
}
