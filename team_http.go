package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"log"
	"net/http"
	"slices"
	"strings"
	"time"
)

type teamContextKey struct{}
type teamRequest struct {
	user   teamUser
	target string
}

func teamIdentity(r *http.Request) teamUser {
	if t, ok := r.Context().Value(teamContextKey{}).(*teamRequest); ok {
		return t.user
	}
	return teamUser{}
}
func teamTarget(r *http.Request, target string) {
	if t, ok := r.Context().Value(teamContextKey{}).(*teamRequest); ok {
		t.target = target
	}
}
func (s *teamService) authenticate(r *http.Request) (teamUser, time.Time) {
	id := r.Header.Get("X-DataDeck-Session")
	cookie, err := r.Cookie("dd_" + id)
	if err != nil || id == "" {
		return teamUser{}, time.Time{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[id]
	if !ok || sha256.Sum256([]byte(cookie.Value)) != sess.Secret {
		return teamUser{}, time.Time{}
	}
	u := s.users[sess.Name]
	if !time.Now().Before(sess.Until) || u.Disabled {
		delete(s.sessions, id)
		return teamUser{}, time.Time{}
	}
	return u, sess.Until
}
func (s *teamService) routes(h *hub, mux *http.ServeMux) {
	mux.HandleFunc("GET /api/team/session", func(w http.ResponseWriter, r *http.Request) {
		if s == nil {
			respond(w, 200, map[string]bool{"enabled": false})
			return
		}
		u, until := s.authenticate(r)
		respond(w, 200, map[string]any{"enabled": true, "personal": s.personal, "name": u.Name, "role": u.Role, "until": until})
	})
	if s == nil {
		return
	}
	mux.HandleFunc("POST /api/team/login", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Name     string `json:"name"`
			Password string `json:"password"`
		}
		if !decode(w, r, &in) {
			return
		}
		if !teamName.MatchString(in.Name) || len(in.Password) > 256 {
			fail(w, 401, teamLoginError)
			return
		}
		id, secret, u, until, err := s.login(in.Name, in.Password)
		if err != nil {
			if err == errLoginLimited {
				fail(w, 429, err)
			} else {
				fail(w, 401, err)
			}
			return
		}
		teamTarget(r, u.Name)
		http.SetCookie(w, &http.Cookie{Name: "dd_" + id, Value: secret, Secure: r.TLS != nil, Path: "/api/", HttpOnly: true, SameSite: http.SameSiteStrictMode, Expires: until})
		respond(w, 200, map[string]any{"enabled": true, "personal": s.personal, "name": u.Name, "role": u.Role, "until": until, "session": id})
	})
	mux.HandleFunc("POST /api/team/logout", func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-DataDeck-Session")
		s.mu.Lock()
		delete(s.sessions, id)
		s.mu.Unlock()
		clearTeamCookie(w, id, r.TLS != nil)
		respond(w, 200, true)
	})
	mux.HandleFunc("POST /api/team/password", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Old      string `json:"old"`
			Password string `json:"password"`
		}
		if !decode(w, r, &in) {
			return
		}
		if err := s.changePassword(teamIdentity(r).Name, in.Old, in.Password); err != nil {
			fail(w, 400, err)
			return
		}
		clearTeamCookie(w, r.Header.Get("X-DataDeck-Session"), r.TLS != nil)
		respond(w, 200, true)
	})
	mux.HandleFunc("GET /api/team/audit", s.auditList)
	if s.personal {
		return
	}
	mux.HandleFunc("GET /api/team", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		users := make([]teamUser, 0, len(s.users))
		for _, u := range s.users {
			users = append(users, u)
		}
		s.mu.Unlock()
		slices.SortFunc(users, func(a, b teamUser) int { return strings.Compare(a.Name, b.Name) })
		respond(w, 200, map[string]any{"users": users, "assets": h.teamAssets()})
	})
	for _, pattern := range []string{"POST /api/team/users", "PUT /api/team/users/{name}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			var in teamEdit
			if !decode(w, r, &in) {
				return
			}
			if r.Method == "PUT" && in.Name != r.PathValue("name") {
				fail(w, 400, teamDenied)
				return
			}
			if err := s.edit(teamIdentity(r).Name, in, r.Method == "POST", h.teamAssets()); err != nil {
				fail(w, 400, err)
				return
			}
			target := in.Name + " · " + in.Role
			if in.Disabled {
				target += " · 停用"
			}
			if in.Password != "" && r.Method == "PUT" {
				target += " · 重置密码"
			}
			teamTarget(r, target)
			respond(w, 200, true)
		})
	}

}
func clearTeamCookie(w http.ResponseWriter, id string, secure bool) {
	http.SetCookie(w, &http.Cookie{Name: "dd_" + id, Value: "", Secure: secure, Path: "/api/", HttpOnly: true, SameSite: http.SameSiteStrictMode, MaxAge: -1})
}
func (u teamUser) permitted(pattern string) bool {
	if u.Role == "admin" {
		return true
	}
	switch pattern {
	case "POST /api/team/logout", "POST /api/team/password", "GET /api/sources", "GET /api/live/{source}":
		return true
	case "POST /api/query", "GET /api/sources/{id}/schema":
		return u.Role == "analyst"
	}
	return false
}
func (u teamUser) canQuery(src *source, q query) bool {
	if u.Name == "" || u.Role == "admin" {
		return true
	}
	if u.Role != "analyst" || !u.allows(src) || q.Token != "" || q.Confirm != "" {
		return false
	}
	if src.Info.Kind == "redis" {
		_, write, err := parseRedis(q.Text)
		return err == nil && !write
	}
	if src.Info.Kind == "kafka" {
		cmd, err := parseKafka(q.Text)
		return err == nil && !cmd.write
	}
	if src.Info.Kind == "elasticsearch" {
		_, err := parseElasticsearch(q.Text)
		return err == nil
	}
	if src.Info.Kind == "mongodb" {
		_, err := parseMongo(q.Text)
		return err == nil
	}
	if src.Info.Kind == "rabbitmq" {
		_, err := parseRabbit(q.Text)
		return err == nil
	}
	if src.Info.Kind == "rocketmq" {
		_, err := parseRocket(q.Text)
		return err == nil
	}
	return engineSupports(src.Info.Kind, "sql") && validateCheckSQL(q.Text) == nil
}
func (u teamUser) scoped() bool { return u.Name != "" && u.Role != "admin" }

type auditWriter struct {
	http.ResponseWriter
	status int
}

func (w *auditWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *auditWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}
func (w *auditWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.status = 200
	}
	return w.ResponseWriter.Write(data)
}

// Keep detailed reads in the audit trail without recording routine polling.
func auditRead(route string) bool {
	switch route {
	case "GET /api/sources/{id}/schema", "GET /api/diagnostics/{source}/{view}",
		"GET /api/sync/{id}/reconcile", "GET /api/alerts/incidents/{id}", "GET /api/performance/{id}/slow":
		return true
	}
	return strings.Contains(route, "download")
}

// Authorize by the standard mux's matched pattern, never by an untrusted
// path prefix. Every new API is administrator-only unless explicitly listed.
func (s *teamService) serve(mux *http.ServeMux, w http.ResponseWriter, r *http.Request) {
	if s == nil {
		mux.ServeHTTP(w, r)
		return
	}
	_, route := mux.Handler(r)
	switch route {
	case "GET /metrics": // Standalone bearer authentication. Session cookies cannot grant a scrape.
		mux.ServeHTTP(w, r)
		return
	case "GET /", "GET /healthz", "GET /readyz", "GET /logo.svg", "GET /api/team/session":
		mux.ServeHTTP(w, r)
		return
	}
	t := &teamRequest{}
	if route != "POST /api/team/login" {
		t.user, _ = s.authenticate(r)
	}
	code := 0
	if route != "POST /api/team/login" {
		if t.user.Name == "" {
			code = 401
		} else if !t.user.permitted(route) {
			code = 403
		}
	}
	r = r.WithContext(context.WithValue(r.Context(), teamContextKey{}, t))
	// Avoid filling the audit log with the normal background refresh loop.
	if code == 0 && (r.Method == "GET" || r.Method == "HEAD") && !auditRead(route) {
		mux.ServeHTTP(w, r)
		return
	}
	actor := t.user.Name
	if actor == "" {
		actor = "anonymous"
	}
	if !strings.Contains(route, " /api/") {
		route = "unmatched"
	}
	result, err := s.db.Exec("INSERT INTO events(at,actor,route,target,status) VALUES(?,?,?,'',0)", time.Now().UTC().Format(time.RFC3339Nano), actor, route)
	if err != nil {
		if route == "POST /api/team/logout" && code == 0 {
			mux.ServeHTTP(w, r)
			return
		}
		fail(w, 503, teamStorageError)
		return
	}
	id, _ := result.LastInsertId()
	wrapped := &auditWriter{ResponseWriter: w}
	defer func() {
		if route == "POST /api/team/login" && wrapped.status == 200 {
			actor = t.target
			t.target = ""
		}
		if t.target == "" && dingMessageID.MatchString(r.PathValue("id")) {
			t.target = r.PathValue("id")
			if action := r.PathValue("action"); slices.Contains([]string{"run", "cancel", "delete", "pause", "enable"}, action) {
				t.target = action + " · " + t.target
			}
		}
		if _, err := s.db.Exec("UPDATE events SET actor=?,target=?,status=? WHERE id=?", actor, t.target, wrapped.status, id); err != nil {
			log.Print("团队审计结果写入失败，请检查状态目录")
		}
	}()
	switch code {
	case 401:
		fail(wrapped, 401, errors.New("请登录或重新登录"))
	case 403:
		fail(wrapped, 403, teamDenied)
	default:
		mux.ServeHTTP(wrapped, r)
	}
}

type teamEvent struct {
	ID     int64  `json:"id"`
	At     string `json:"at"`
	Actor  string `json:"actor"`
	Route  string `json:"route"`
	Target string `json:"target"`
	Status int    `json:"status"`
}

func (s *teamService) auditList(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.Query("SELECT id,at,actor,route,target,status FROM events ORDER BY id DESC LIMIT 5000")
	if err != nil {
		fail(w, 500, teamStorageError)
		return
	}
	defer rows.Close()
	events := []teamEvent{}
	for rows.Next() {
		var e teamEvent
		if rows.Scan(&e.ID, &e.At, &e.Actor, &e.Route, &e.Target, &e.Status) != nil {
			fail(w, 500, teamStorageError)
			return
		}
		events = append(events, e)
	}
	if rows.Err() != nil {
		fail(w, 500, teamStorageError)
		return
	}
	respond(w, 200, events)
}
