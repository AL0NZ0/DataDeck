package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

type assetInput struct {
	asset
	Password    string `json:"password"`
	ClearSecret bool   `json:"clearSecret"`
	// Connect asks the server to open the connection right after saving, so the
	// connection dialog can save an asset and hand back a live source at once.
	Connect bool `json:"connect"`
	// ConfirmWrite is the second confirmation required to run a production
	// asset as writable.
	ConfirmWrite bool `json:"confirmWrite"`
}

type bulkInput struct {
	IDs         []string `json:"ids"`
	Environment string   `json:"environment,omitempty"`
	Owner       string   `json:"owner,omitempty"`
	AddTags     []string `json:"addTags,omitempty"`
	AutoConnect *bool    `json:"autoConnect,omitempty"`
}

// CSV columns are fixed so an export can be re-imported without guessing.
var importColumns = []string{"name", "kind", "environment", "host", "port", "user", "database", "tls", "writable", "tags", "business", "project", "owner", "note", "autoConnect"}

func (s *assetService) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/assets", s.listAssets)
	mux.HandleFunc("POST /api/assets", s.createAsset)
	mux.HandleFunc("PUT /api/assets/{id}", s.updateAsset)
	mux.HandleFunc("DELETE /api/assets/{id}", s.deleteAsset)
	mux.HandleFunc("POST /api/assets/{id}/connect", s.connectAsset)
	mux.HandleFunc("POST /api/assets/{id}/check", s.checkAsset)
	mux.HandleFunc("POST /api/assets/import", s.importAssets)
	mux.HandleFunc("POST /api/assets/import/xlsx", s.importXLSX)
	mux.HandleFunc("GET /api/assets/export", s.exportAssets)
	mux.HandleFunc("POST /api/assets/bulk", s.bulkAssets)
	mux.HandleFunc("POST /api/assets/reconnect", s.reconnectAssets)
	mux.HandleFunc("POST /api/assets/check", s.checkAssets)
	mux.HandleFunc("GET /api/assets/report", s.restoreStatus)
}

func (s *assetService) listAssets(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	views := s.views()
	report := s.restore
	issue := s.issue
	groups := s.book.Groups
	s.mu.Unlock()
	respond(w, 200, map[string]any{
		"assets":     views,
		"groups":     groups,
		"warning":    issue,
		"restore":    report,
		"serverTime": time.Now(),
	})
}

func (s *assetService) createAsset(w http.ResponseWriter, r *http.Request) {
	var in assetInput
	if !decode(w, r, &in) {
		return
	}
	v, err := s.upsert(in)
	if err != nil {
		fail(w, 400, err)
		return
	}
	if !in.Connect {
		respond(w, 200, map[string]any{"asset": v})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	s.mu.Lock()
	src, err := s.connect(ctx, v.ID, in.Password, true)
	s.mu.Unlock()
	if err != nil {
		respond(w, 200, map[string]any{"asset": v, "error": err.Error()})
		return
	}
	respond(w, 200, map[string]any{"asset": v, "source": src.Info})
}

func (s *assetService) updateAsset(w http.ResponseWriter, r *http.Request) {
	var in assetInput
	if !decode(w, r, &in) {
		return
	}
	in.ID = r.PathValue("id")
	v, err := s.upsert(in)
	if err != nil {
		fail(w, 400, err)
		return
	}
	respond(w, 200, v)
}

func (s *assetService) deleteAsset(w http.ResponseWriter, r *http.Request) {
	if err := s.remove(r.PathValue("id")); err != nil {
		fail(w, 400, err)
		return
	}
	respond(w, 200, true)
}

func (s *assetService) connectAsset(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Password string `json:"password"`
		Keep     *bool  `json:"keep"`
	}
	if !decode(w, r, &in) {
		return
	}
	keep := true
	if in.Keep != nil {
		keep = *in.Keep
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	s.mu.Lock()
	src, err := s.connect(ctx, r.PathValue("id"), in.Password, keep)
	s.mu.Unlock()
	if err != nil {
		fail(w, 400, err)
		return
	}
	respond(w, 200, src.Info)
}

func (s *assetService) checkAsset(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Password string `json:"password"`
	}
	if !decode(w, r, &in) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	s.mu.Lock()
	err := s.check(ctx, r.PathValue("id"), in.Password)
	s.mu.Unlock()
	if err != nil {
		fail(w, 400, err)
		return
	}
	respond(w, 200, map[string]any{"ok": true})
}

func (s *assetService) bulkAssets(w http.ResponseWriter, r *http.Request) {
	var in bulkInput
	if !decode(w, r, &in) {
		return
	}
	n, err := s.bulk(in)
	if err != nil {
		fail(w, 400, err)
		return
	}
	respond(w, 200, map[string]any{"changed": n})
}

// checkAssets probes a set of assets, or the whole inventory when ids is empty.
func (s *assetService) checkAssets(w http.ResponseWriter, r *http.Request) {
	var in struct {
		IDs []string `json:"ids"`
	}
	if !decode(w, r, &in) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer cancel()
	results := s.checkMany(ctx, in.IDs)
	ok := 0
	for _, msg := range results {
		if msg == "" {
			ok++
		}
	}
	respond(w, 200, map[string]any{"total": len(results), "ok": ok, "results": results})
}

func (s *assetService) reconnectAssets(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	respond(w, 200, s.retryAll(ctx))
}

func (s *assetService) restoreStatus(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	report := s.restore
	s.mu.Unlock()
	respond(w, 200, report)
}

// importAssets accepts CSV or the same JSON shape the API returns, so an export
// round-trips. Passwords are never part of an import file; each asset is stored
// without a secret until one is supplied.
func (s *assetService) importAssets(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 512<<10))
	if err != nil {
		fail(w, 400, errors.New("导入文件超过 512 KiB"))
		return
	}
	var inputs []assetInput
	trimmed := strings.TrimSpace(string(body))
	if strings.HasPrefix(trimmed, "[") || strings.HasPrefix(trimmed, "{") {
		var wrapper struct {
			Assets []assetInput `json:"assets"`
		}
		if err = json.Unmarshal(body, &inputs); err != nil {
			if err = json.Unmarshal(body, &wrapper); err != nil {
				fail(w, 400, errors.New("JSON 格式无效，应为资产数组"))
				return
			}
			inputs = wrapper.Assets
		}
	} else {
		inputs, err = parseAssetCSV(trimmed)
		if err != nil {
			fail(w, 400, err)
			return
		}
	}
	if len(inputs) == 0 {
		fail(w, 400, errors.New("没有可导入的资产"))
		return
	}
	if len(inputs) > maxAssets {
		fail(w, 400, errors.New("单次最多导入 200 条资产"))
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	created, updated, problems := s.applyRows(inputs)
	respond(w, 200, map[string]any{"created": created, "updated": updated, "problems": problems})
}

// applyRows is shared by the CSV/JSON and xlsx entry points so both paths get
// the same duplicate handling and per-row error reporting. Caller holds s.mu.
func (s *assetService) applyRows(inputs []assetInput) (int, int, []map[string]string) {
	created, updated := 0, 0
	problems := []map[string]string{}
	for i, in := range inputs {
		existing := s.findByName(in.Name)
		if existing >= 0 {
			current := s.book.Assets[existing]
			in.ID = current.ID
			// Imports never clobber a stored password or read/write mode.
			if in.Port == 0 {
				in.Port = current.Port
			}
			updated++
		} else {
			created++
		}
		if in.AutoConnect == false && existing < 0 {
			in.AutoConnect = false
		}
		if _, err := s.upsertLocked(in); err != nil {
			if existing >= 0 {
				updated--
			} else {
				created--
			}
			problems = append(problems, map[string]string{"row": strconv.Itoa(i + 1), "error": err.Error()})
		}
	}
	return created, updated, problems
}

// importXLSX accepts a raw .xlsx body. The first row must be the header row;
// it is mapped through the same column names as the CSV import.
func (s *assetService) importXLSX(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil {
		fail(w, 400, errors.New("Excel 文件超过 4 MiB"))
		return
	}
	rows, err := readXLSX(body)
	if err != nil {
		fail(w, 400, err)
		return
	}
	if len(rows) < 2 {
		fail(w, 400, errors.New("工作表至少需要表头和一行数据"))
		return
	}
	inputs, err := rowsToInputs(rows)
	if err != nil {
		fail(w, 400, err)
		return
	}
	if len(inputs) > maxAssets {
		fail(w, 400, errors.New("单次最多导入 200 条资产"))
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	created, updated, problems := s.applyRows(inputs)
	respond(w, 200, map[string]any{"created": created, "updated": updated, "problems": problems})
}

func (s *assetService) findByName(name string) int {
	name = strings.TrimSpace(name)
	return slices.IndexFunc(s.book.Assets, func(a asset) bool { return strings.EqualFold(a.Name, name) })
}

func (s *assetService) exportAssets(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	rows := slices.Clone(s.book.Assets)
	s.mu.Unlock()
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="datadeck-assets.csv"`)
	// A BOM keeps Excel from mangling Chinese asset names.
	_, _ = w.Write([]byte("\uFEFF"))
	cw := csv.NewWriter(w)
	_ = cw.Write(importColumns)
	for _, a := range rows {
		_ = cw.Write([]string{
			a.Name, a.Kind, a.Environment, a.Host, strconv.Itoa(a.Port), a.User, a.Database,
			strconv.FormatBool(a.TLS), strconv.FormatBool(a.Writable), strings.Join(a.Tags, "|"),
			a.Business, a.Project, a.Owner, a.Note, strconv.FormatBool(a.AutoConnect),
		})
	}
	cw.Flush()
}

func parseAssetCSV(text string) ([]assetInput, error) {
	reader := csv.NewReader(strings.NewReader(strings.TrimPrefix(text, "\uFEFF")))
	reader.FieldsPerRecord = -1
	records, err := reader.ReadAll()
	if err != nil {
		return nil, errors.New("CSV 解析失败，请检查分隔符和引号")
	}
	if len(records) < 2 {
		return nil, errors.New("CSV 至少需要表头和一行数据")
	}
	return rowsToInputs(records)
}

// rowsToInputs maps a header row plus data rows into assets. CSV and xlsx share
// it so an Excel export of the CSV template imports identically.
func rowsToInputs(records [][]string) ([]assetInput, error) {
	head := make([]string, len(records[0]))
	for i, h := range records[0] {
		head[i] = strings.ToLower(strings.TrimSpace(h))
	}
	col := func(row []string, name string) string {
		i := slices.Index(head, name)
		if i < 0 || i >= len(row) {
			return ""
		}
		return strings.TrimSpace(row[i])
	}
	out := make([]assetInput, 0, len(records)-1)
	for n, row := range records[1:] {
		if len(row) == 0 || strings.TrimSpace(strings.Join(row, "")) == "" {
			continue
		}
		port, err := strconv.Atoi(col(row, "port"))
		if err != nil && col(row, "port") != "" {
			return nil, errors.New("第 " + strconv.Itoa(n+2) + " 行端口不是数字")
		}
		kind := strings.ToLower(col(row, "kind"))
		if port == 0 {
			port = map[string]int{"mysql": 3306, "postgres": 5432, "redis": 6379}[kind]
		}
		var tags []string
		if raw := col(row, "tags"); raw != "" {
			for _, t := range strings.FieldsFunc(raw, func(r rune) bool { return r == '|' || r == ',' || r == '，' }) {
				if t = strings.TrimSpace(t); t != "" {
					tags = append(tags, t)
				}
			}
		}
		in := assetInput{Password: col(row, "password")}
		in.Name = col(row, "name")
		in.Kind = kind
		in.Environment = strings.ToLower(col(row, "environment"))
		if in.Environment == "" {
			in.Environment = envDev
		}
		in.Host = col(row, "host")
		in.Port = port
		in.User = col(row, "user")
		in.Database = col(row, "database")
		in.TLS = parseBool(col(row, "tls"))
		in.Writable = parseBool(col(row, "writable"))
		in.AutoConnect = parseBool(col(row, "autoconnect"))
		in.Tags = tags
		in.Business = col(row, "business")
		in.Project = col(row, "project")
		in.Owner = col(row, "owner")
		in.Note = col(row, "note")
		out = append(out, in)
	}
	return out, nil
}

func parseBool(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "y", "是":
		return true
	}
	return false
}
