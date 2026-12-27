package main

import (
	"context"
	"errors"
	"net/http"
	"time"
)

type reconcileTable struct {
	selection
	Reason string `json:"reason,omitempty"`
}

type reconcilePreview struct {
	Source string           `json:"source"`
	Target string           `json:"target"`
	Tables []reconcileTable `json:"tables"`
}

// This endpoint only previews the tables of a saved incremental job.
// The ordinary automation service saves, authorizes and runs the independent
// read-only comparison. Never copy the sync cursor into its table selection.
func (s *syncService) reconcileHTTP(w http.ResponseWriter, r *http.Request) {
	if u := teamIdentity(r); u.Name == "" || u.Role != "admin" {
		fail(w, http.StatusForbidden, teamDenied)
		return
	}
	id := r.PathValue("id")
	s.mu.Lock()
	_, job := s.find(id)
	s.mu.Unlock()
	if job == nil {
		fail(w, http.StatusNotFound, errors.New("同步任务不存在"))
		return
	}
	if job.Mode != "incremental" {
		fail(w, http.StatusBadRequest, errors.New("仅增量同步任务支持创建周期对账"))
		return
	}
	a, b := s.resolve(job)
	if validSyncPair(a, b) != nil || validReadPair(a, b) != nil {
		fail(w, http.StatusConflict, errors.New("连接已断开、身份已变化或当前引擎不支持对账"))
		return
	}
	teamTarget(r, grantKey(a)[:12]+"→"+grantKey(b)[:12])
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	tables, err := reconcileTables(ctx, a, b, job.Tables)
	s.mu.Lock()
	_, current := s.find(id)
	s.mu.Unlock()
	if current != job || s.h.get(a.Info.ID) != a || s.h.get(b.Info.ID) != b {
		fail(w, http.StatusConflict, errors.New("同步任务或连接已变化，请重新打开对账"))
		return
	}
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	respond(w, http.StatusOK, reconcilePreview{Source: a.Info.ID, Target: b.Info.ID, Tables: tables})
}

func reconcileTables(ctx context.Context, a, b *source, selections []selection) ([]reconcileTable, error) {
	if err := checkServers(ctx, a, b); err != nil {
		return nil, err
	}
	from, err := loadTables(ctx, a)
	if err != nil {
		return nil, err
	}
	to, err := loadTables(ctx, b)
	if err != nil {
		return nil, err
	}
	tables := make([]reconcileTable, 0, len(selections))
	for _, sel := range selections {
		item := reconcileTable{selection: selection{Name: sel.Name, Namespace: sel.Namespace}}
		src, hasSource := from[tableKey(sel.Namespace, sel.Name)]
		dst, hasTarget := to[tableKey(targetNamespace(sel.Namespace, b), sel.Name)]
		switch {
		case !hasSource:
			item.Reason = "源表不存在或不可见"
		case !hasTarget:
			item.Reason = "目标表不存在或不可见"
		default:
			// Match exactly the same key, column and temporal rules as a real
			// comparison. No table data is read while choosing a schedule.
			pair := comparison{src: a, dst: b, from: src, to: dst}
			if err := pair.align(); err != nil {
				item.Reason = err.Error()
			}
		}
		tables = append(tables, item)
	}
	return tables, nil
}
