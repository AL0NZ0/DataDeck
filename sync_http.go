package main

import (
	"context"
	"net/http"
	"time"
)

func (s *syncService) routes(mux *http.ServeMux) {
	s.compareRoutes(mux)
	mux.HandleFunc("POST /api/sync/{id}/review", s.reviewHTTP)
	mux.HandleFunc("POST /api/sync/writes/{id}/review", s.reviewWriteHTTP)
	mux.HandleFunc("POST /api/sync/ddl/preview", s.previewHTTP)
	mux.HandleFunc("POST /api/sync/ddl/apply", s.applyHTTP)
	mux.HandleFunc("GET /api/sync", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		s.mu.Lock()
		jobs, writes := s.listLocked(), writeViews(s.writes)
		s.mu.Unlock()
		respond(w, 200, map[string]any{"jobs": jobs, "writes": writes, "timezone": time.Now().Location().String(), "serverTime": time.Now(), "dingTalk": s.alertStatus})
	})
	save := func(w http.ResponseWriter, r *http.Request) {
		var spec syncSpec
		if !decode(w, r, &spec) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		id, err := s.put(ctx, r.PathValue("id"), spec)
		if err != nil {
			fail(w, 400, err)
			return
		}
		respond(w, 200, map[string]string{"id": id})
	}
	mux.HandleFunc("POST /api/sync", save)
	mux.HandleFunc("PUT /api/sync/{id}", save)
	mux.HandleFunc("DELETE /api/sync/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := s.remove(r.PathValue("id")); err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, 200, true)
	})
	mux.HandleFunc("POST /api/sync/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		var c syncConfirmation
		if !decode(w, r, &c) {
			return
		}
		token, err := s.action(r.PathValue("id"), r.PathValue("action"), c)
		if err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, 200, syncConfirmation{Token: token})
	})
}
