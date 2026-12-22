package main

import (
	"errors"
	"io"
	"net/http"
)

func (r *profileRegistry) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/profiles/runtime", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		pending := len(r.running) > 0
		r.mu.Unlock()
		respond(w, 200, map[string]any{"pending": pending, "sources": r.h.list()})
	})
	mux.HandleFunc("GET /api/profiles", func(w http.ResponseWriter, req *http.Request) {
		respond(w, 200, r.list())
	})
	for _, pattern := range []string{"POST /api/profiles", "PUT /api/profiles/{id}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, req *http.Request) {
			var input profileEdit
			if !decode(w, req, &input) {
				return
			}
			saved, err := r.edit(req.PathValue("id"), input)
			if err != nil {
				fail(w, 400, err)
				return
			}
			respond(w, 200, saved)
		})
	}
	mux.HandleFunc("DELETE /api/profiles/{id}", func(w http.ResponseWriter, req *http.Request) {
		if err := r.remove(req.PathValue("id")); err != nil {
			fail(w, 409, err)
			return
		}
		respond(w, 200, true)
	})
	for _, op := range []string{"connect", "check"} {
		mux.HandleFunc("POST /api/profiles/{id}/"+op, func(w http.ResponseWriter, req *http.Request) {
			var input struct {
				Password string `json:"password"`
			}
			if !decode(w, req, &input) {
				return
			}
			src, err := r.run(req.Context(), req.PathValue("id"), input.Password, op == "connect")
			if err != nil {
				fail(w, 400, err)
				return
			}
			respond(w, 200, src)
		})
	}
	mux.HandleFunc("POST /api/profiles/import", func(w http.ResponseWriter, req *http.Request) {
		raw, err := io.ReadAll(http.MaxBytesReader(w, req.Body, 2<<20))
		if err != nil {
			fail(w, 400, errors.New("上传文件不得超过 2 MiB"))
			return
		}
		data, err := parseProfiles(raw)
		if err == nil {
			err = r.importProfiles(data, req.URL.Query().Get("apply") == "1")
		}
		if err != nil {
			fail(w, 400, err)
			return
		}
		respond(w, 200, data)
	})
}
