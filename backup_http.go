package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"
)

func (b *backupService) beginBackup(ctx context.Context, req backupRequest) error {
	src := b.h.get(req.Source)
	if req.Remote && b.store == nil {
		return errors.New("对象存储未配置")
	}
	if _, err := chooseTables(ctx, src, req.Scope, req.Tables); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.h.get(req.Source) != src {
		return errors.New("源连接已变化")
	}
	return b.launchLocked(backupOperation{Kind: "backup", SourceName: src.Info.Name, sourceID: req.Source}, func(ctx context.Context) (string, error) {
		return b.runBackup(ctx, src, req, "", 0)
	})
}

func (b *backupService) fileAction(id, action string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.active != nil {
		return errBackupBusy
	}
	i, e := b.entry(id)
	if i < 0 {
		return errArchive
	}
	if action == "delete" {
		return b.eraseLocal(id)
	}
	if b.store == nil {
		return errors.New("对象存储未配置")
	}
	if !e.matchesStore(b.store) {
		return errBackupLocation
	}
	message := "上传完成，远端副本待核验"
	switch action {
	case "upload":
		if !e.canUpload() {
			return errBackupUpload
		}
	case "fetch":
		_, err := os.Lstat(b.path(id))
		if !errors.Is(err, os.ErrNotExist) || !e.tracksRemote() {
			return errors.New("文件已在本地或远端副本缺失")
		}
		message = "下载完成，已校验备份"
	default:
		return errors.New("未知文件操作")
	}
	kind := action
	if action == "fetch" {
		kind = "download"
	}
	return b.launchLocked(backupOperation{Kind: kind, SourceName: e.SourceName}, func(ctx context.Context) (string, error) {
		if err := b.transfer(ctx, e, action); err != nil {
			return "", err
		}
		return message, nil
	})
}

func (b *backupService) protection(enabled bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	old := b.ProtectWrites
	b.ProtectWrites = enabled
	if err := b.save(); err != nil {
		b.ProtectWrites = old
		return err
	}
	return nil
}

func (b *backupService) routes(mux *http.ServeMux) {
	ok := func(w http.ResponseWriter, code int, err error) {
		if err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, code, true)
	}
	mux.HandleFunc("GET /api/backups", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, b.snapshot()) })
	mux.HandleFunc("POST /api/backups", func(w http.ResponseWriter, r *http.Request) {
		var req backupRequest
		if decode(w, r, &req) {
			ok(w, 202, b.beginBackup(r.Context(), req))
		}
	})
	mux.HandleFunc("POST /api/backups/plans", func(w http.ResponseWriter, r *http.Request) {
		var req backupSchedule
		if decode(w, r, &req) {
			ok(w, 201, b.addPlan(r.Context(), req))
		}
	})
	mux.HandleFunc("POST /api/backups/protection", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Enabled *bool `json:"enabled"`
		}
		if !decode(w, r, &req) {
			return
		}
		if req.Enabled == nil {
			fail(w, 400, errors.New("请选择保护状态"))
			return
		}
		ok(w, 200, b.protection(*req.Enabled))
	})
	mux.HandleFunc("POST /api/backups/plans/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		if !decode(w, r, &struct{}{}) {
			return
		}
		action := r.PathValue("action")
		if action != "enable" && action != "pause" {
			fail(w, 400, errors.New("无效的计划操作"))
			return
		}
		ok(w, 200, b.planAction(r.PathValue("id"), action))
	})
	mux.HandleFunc("DELETE /api/backups/plans/{id}", func(w http.ResponseWriter, r *http.Request) { ok(w, 200, b.planAction(r.PathValue("id"), "delete")) })
	mux.HandleFunc("DELETE /api/backups/{id}", func(w http.ResponseWriter, r *http.Request) { ok(w, 200, b.fileAction(r.PathValue("id"), "delete")) })
	for _, action := range []string{"upload", "fetch"} {
		mux.HandleFunc("POST /api/backups/{id}/"+action, func(w http.ResponseWriter, r *http.Request) {
			if decode(w, r, &struct{}{}) {
				ok(w, 202, b.fileAction(r.PathValue("id"), action))
			}
		})
	}
	mux.HandleFunc("GET /api/backups/{id}/download", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		i, e := b.entry(r.PathValue("id"))
		b.mu.Unlock()
		if i < 0 || !e.Local {
			fail(w, 404, errArchive)
			return
		}
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(30 * time.Minute))
		f, err := verifyBackup(r.Context(), b.path(e.ID), e)
		if err != nil {
			fail(w, 409, err)
			return
		}
		defer f.Close()
		w.Header().Set("Content-Disposition", "attachment; filename="+e.ID+".ddbak")
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeContent(w, r, e.ID+".ddbak", e.Created, f)
	})
	mux.HandleFunc("POST /api/backups/{id}/preview", func(w http.ResponseWriter, r *http.Request) {
		var req restoreRequest
		if !decode(w, r, &req) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		defer cancel()
		preview, err := b.preview(ctx, r.PathValue("id"), req)
		if err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, 200, preview)
	})
	mux.HandleFunc("POST /api/backups/restores/{id}/review", b.reviewRestoreHTTP)
	mux.HandleFunc("POST /api/backups/restore", func(w http.ResponseWriter, r *http.Request) {
		u := teamIdentity(r)
		if u.Name == "" || u.Role != "admin" {
			fail(w, 403, teamDenied)
			return
		}
		var req syncConfirmation
		if decode(w, r, &req) {
			id, err := b.startRestoreAs(req, u.Name)
			if err == nil {
				teamTarget(r, "restore · "+id)
			}
			ok(w, 202, err)
		}
	})
}

// Called only after the operation itself has been authorized. Any failure to
// take a requested safety copy prevents the caller from proceeding to write.
func (b *backupService) protect(ctx context.Context, dst *source, tables []selection, bind func(string) error) error {
	if b == nil {
		return bind("")
	}
	b.mu.Lock()
	if !b.ProtectWrites {
		b.mu.Unlock()
		return bind("")
	}
	err := b.reserve(backupOperation{Kind: "protect", SourceName: dst.Info.Name, sourceID: dst.Info.ID})
	b.mu.Unlock()
	if err != nil {
		return fmt.Errorf("写入前保护备份未完成：%w", err)
	}
	req := backupRequest{Source: dst.Info.ID, Scope: "selected", Tables: tables}
	if len(tables) == 0 {
		req.Scope = "all"
	}
	entry, err := b.capture(ctx, dst, req, "safety", "")
	if err != nil {
		err = fmt.Errorf("保护备份失败，已阻止写入：%w", err)
		b.finish("", err)
		return err
	}
	// Keep the reservation until the owner has persisted the binding.
	// The callback takes jobs.mu, so it must run outside b.mu.
	if err = bind(entry.ID); err != nil {
		err = fmt.Errorf("保护备份已保留，但无法关联执行记录，已阻止写入：%w", err)
		b.finish("", err)
		return err
	}
	b.finish(fmt.Sprintf("写入前已备份 %d 张表", len(entry.Tables)), nil)
	return nil
}
