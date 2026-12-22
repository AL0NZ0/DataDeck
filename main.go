package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

//go:embed web/static
var assets embed.FS

func main() {
	port := flag.Int("port", 7788, "local HTTP port")
	bridge := flag.Bool("container-network", false, "listen on the container network (publish to host loopback only)")
	check := flag.Bool("healthcheck", false, "check a running local instance and exit")
	backupDir := flag.String("backup-dir", "", "private archive and catalog directory")
	state := flag.String("sync-state", "", "sync state path (default .datadeck/sync-PORT.json)")
	flag.Parse()
	if *check {
		if err := checkHealth(*port); err != nil {
			log.Fatal(err)
		}
		return
	}
	if _, err := assets.Open("web/static/app/index.html"); err != nil {
		log.Fatal("请先执行 make build 构建前端")
	}
	hub, err := newHub()
	if err != nil {
		log.Fatal(err)
	}
	defer hub.close()
	host := "127.0.0.1"
	if *bridge {
		host = "0.0.0.0"
		log.Print("容器网络监听已开启。端口只可发布到宿主机回环地址。")
	}
	addr := net.JoinHostPort(host, strconv.Itoa(*port))
	srv := &http.Server{Addr: addr, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 75 * time.Second, IdleTimeout: 60 * time.Second}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	if *state == "" {
		*state = fmt.Sprintf(".datadeck/sync-%d.json", *port)
	}
	mode := os.Getenv("DATADECK_TEAM_REQUIRED")
	if mode == "" {
		mode = "false"
	}
	required, err := strconv.ParseBool(mode)
	if err != nil {
		log.Fatal("DATADECK_TEAM_REQUIRED 应为 true 或 false")
	}
	hub.team, err = newTeam(*state+".team.sqlite", os.Getenv("DATADECK_ADMIN_PASSWORD"), required)
	if err != nil {
		log.Fatal(err)
	}
	if _, err = newSyncService(hub, *state); err != nil {
		log.Fatal(err)
	}
	if *backupDir == "" {
		*backupDir = *state + ".backups"
	}
	if _, err = newBackupService(hub, *backupDir); err != nil {
		log.Fatal(err)
	}
	hub.inspection = newInspectionService(hub, *state+".inspection")
	hub.alerts, err = newAlertService(hub, *state+".alerts.json")
	if err != nil {
		log.Fatal(err)
	}
	hub.performance, err = newPerformance(hub, *state+".performance.sqlite")
	if err != nil {
		log.Fatal(err)
	}
	hub.changes, err = newChanges(hub, *state+".changes.json")
	if err != nil {
		log.Fatal(err)
	}
	hub.automation, err = newAutomation(hub, *state)
	if err != nil {
		log.Fatal(err)
	}
	if err = startProfiles(hub, *state); err != nil {
		log.Fatal(err)
	}
	srv.Handler = handler(hub)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
		close(done)
	}()
	fmt.Printf("DataDeck · http://%s\n", listener.Addr())
	if err = srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-done
}

func checkHealth(port int) error {
	client := &http.Client{
		Timeout:       3 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/healthz")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return errors.New("DataDeck 健康检查失败")
	}
	return nil
}

func respond(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func fail(w http.ResponseWriter, code int, err error) {
	msg := err.Error()
	if errors.Is(err, context.DeadlineExceeded) {
		msg = "执行超时，请缩小查询范围或调整超时时间"
	}
	if len(msg) > 1500 {
		msg = msg[:1500] + "…"
	}
	respond(w, code, map[string]string{"error": msg})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(&struct{}{}) != io.EOF {
		fail(w, 400, errors.New("请求格式无效或超过 256 KiB"))
		return false
	}
	return true
}

func handler(h *hub) http.Handler {
	mux := http.NewServeMux()
	h.team.routes(h, mux)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/live/{source}", liveHandler(h))
	if h.automation != nil {
		h.automation.routes(mux)
	}
	if h.changes != nil {
		h.changes.routes(mux)
	}
	if h.performance != nil {
		h.performance.routes(mux)
	}
	if h.backups != nil {
		h.backups.routes(mux)
	}
	if h.alerts != nil {
		h.alerts.routes(mux)
	}
	if h.inspection != nil {
		h.inspection.routes(mux)
	}
	add := h.add
	if h.profiles != nil {
		h.profiles.routes(mux)
		add = h.profiles.registerTemporary
	}
	remove := h.remove
	if h.jobs != nil {
		h.jobs.routes(mux)
		remove = h.jobs.disconnect
	}
	mux.HandleFunc("GET /api/sources", func(w http.ResponseWriter, r *http.Request) {
		list := h.list()
		if u := teamIdentity(r); u.scoped() {
			filtered := []info{}
			for _, i := range list {
				if u.allows(h.get(i.ID)) {
					filtered = append(filtered, i)
				}
			}
			list = filtered
		}
		respond(w, 200, list)
	})
	connect := func(w http.ResponseWriter, r *http.Request) {
		var cfg config
		if !decode(w, r, &cfg) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		s, err := openSource(ctx, cfg)
		if err != nil {
			fail(w, 400, err)
			return
		}
		if r.URL.Path == "/api/test" {
			s.close()
		} else if err = add(s); err != nil {
			s.close()
			fail(w, 409, err)
			return
		}
		respond(w, 200, s.Info)
	}
	mux.HandleFunc("POST /api/test", connect)
	mux.HandleFunc("POST /api/sources", connect)
	mux.HandleFunc("DELETE /api/sources/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := remove(r.PathValue("id")); err != nil {
			fail(w, 400, err)
			return
		}
		respond(w, 200, true)
	})
	mux.HandleFunc("GET /api/sources/{id}/schema", func(w http.ResponseWriter, r *http.Request) {
		s := h.get(r.PathValue("id"))
		if u := teamIdentity(r); u.scoped() && !u.allows(s) {
			fail(w, 403, teamDenied)
			return
		}
		if s != nil {
			teamTarget(r, grantKey(s)[:12])
		}
		if s == nil {
			fail(w, 404, errors.New("连接已断开，请重新连接"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		schema, err := s.schema(ctx)
		if err != nil {
			fail(w, 400, err)
			return
		}
		respond(w, 200, schema)
	})
	mux.HandleFunc("POST /api/export", exportHandler(h))
	mux.HandleFunc("POST /api/query", func(w http.ResponseWriter, r *http.Request) {
		var q query
		if !decode(w, r, &q) {
			return
		}
		s := h.get(q.Source)
		if !teamIdentity(r).canQuery(s, q) {
			fail(w, 403, teamDenied)
			return
		}
		if s != nil {
			teamTarget(r, grantKey(s)[:12])
		}
		if s == nil {
			fail(w, 404, errors.New("找不到数据源，请重新连接"))
			return
		}
		if q.Timeout < 1 || q.Timeout > 60 {
			q.Timeout = 15
		}
		if q.Limit < 1 || q.Limit > 5000 {
			q.Limit = 500
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Duration(q.Timeout)*time.Second)
		defer cancel()
		start := time.Now()
		var finish func(bool)
		if s.Info.Kind == "sqlite" {
			finish = s.workbench.begin(q.Text)
		}
		res, err := s.run(ctx, q)
		if finish != nil {
			finish(err != nil)
		}
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			fail(w, 400, err)
			return
		}
		res.Elapsed = float64(time.Since(start).Microseconds()) / 1000
		respond(w, 200, res)
	})
	mux.HandleFunc("GET /api/", func(w http.ResponseWriter, r *http.Request) { fail(w, 404, errors.New("接口不存在")) })
	static, _ := fs.Sub(assets, "web/static/app")
	mux.Handle("GET /", http.FileServerFS(static))
	mux.HandleFunc("GET /logo.svg", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, assets, "web/static/logo.svg")
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		origin := r.Header.Get("Origin")
		if err != nil || (host != "127.0.0.1" && host != "localhost") ||
			(origin != "" && origin != "http://"+r.Host) ||
			(strings.HasPrefix(r.URL.Path, "/api/") && r.Header.Get("X-DataDeck") != "1") {
			http.Error(w, "仅允许本机同源访问", 403)
			return
		}
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-store")
		h.team.serve(mux, w, r)
	})
}
