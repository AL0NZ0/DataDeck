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
	mux.HandleFunc("POST /api/profiles/{id}/impact", func(w http.ResponseWriter, req *http.Request) {
		if u := teamIdentity(req); u.Name == "" || u.Role != "admin" {
			fail(w, 403, teamDenied)
			return
		}
		var input struct {
			profileEdit
			Action string `json:"action"`
		}
		if !decode(w, req, &input) {
			return
		}
		input.session = req.Header.Get("X-DataDeck-Session")
		var result profileImpact
		var err error
		switch input.Action {
		case "edit":
			_, err = r.saveProfile(req.PathValue("id"), input.profileEdit, &result)
		case "delete":
			err = r.removeProfile(req.PathValue("id"), input.profileEdit, &result)
		default:
			err = errors.New("请选择编辑或删除资产")
		}
		if err != nil {
			profileError(w, err)
			return
		}
		respond(w, 200, result)
	})
	for _, pattern := range []string{"POST /api/profiles", "PUT /api/profiles/{id}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, req *http.Request) {
			var input profileEdit
			if !decode(w, req, &input) {
				return
			}
			input.session = req.Header.Get("X-DataDeck-Session")
			saved, err := r.edit(req.PathValue("id"), input)
			if err != nil {
				profileError(w, err)
				return
			}
			respond(w, 200, saved)
		})
	}
	mux.HandleFunc("DELETE /api/profiles/{id}", func(w http.ResponseWriter, req *http.Request) {
		var input struct {
			Token   string `json:"token"`
			Version string `json:"version"`
		}
		if req.ContentLength != 0 && !decode(w, req, &input) {
			return
		}
		if err := r.removeProfile(req.PathValue("id"), profileEdit{Token: input.Token, Version: input.Version, session: req.Header.Get("X-DataDeck-Session")}, nil); err != nil {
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

func profileError(w http.ResponseWriter, err error) {
	if errors.Is(err, errProfileReview) || errors.Is(err, errProfileVersion) {
		fail(w, http.StatusConflict, err)
		return
	}
	fail(w, http.StatusBadRequest, err)
}
