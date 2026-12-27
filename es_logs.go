package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	esLogsLimit     = 100
	esLogsMaxBytes  = 4 << 20
	esLogValueLimit = 4096
)

type esLogQuery struct {
	Index     string    `json:"index"`
	TimeField string    `json:"timeField"`
	Start     time.Time `json:"start"`
	End       time.Time `json:"end"`
	Field     string    `json:"field"`
	Keyword   string    `json:"keyword"`
}

// Only explicit, dotted field names. Reject metadata, wildcards and source
// filtering syntax; the server owns all search operators and the HTTP path.
var esLogField = regexp.MustCompile(`^[@\p{L}\p{N}][@\p{L}\p{N}_-]*(\.[@\p{L}\p{N}][@\p{L}\p{N}_-]*)*$`)

func (q esLogQuery) validate(pattern string) error {
	if validElasticsearchIndex(q.Index) != nil || strings.Contains(q.Index, "*") || len(q.Index) > 255 || !esVisibleIndex(q.Index, pattern) {
		return errors.New("请选择单个可见的 Elasticsearch 索引")
	}
	if pattern != "" {
		match, err := path.Match(pattern, q.Index)
		if validElasticsearchIndex(pattern) != nil || err != nil || !match {
			return errors.New("索引不在当前连接的默认索引范围内")
		}
	}
	if len(q.TimeField) > 255 || len(q.Field) > 255 || !esLogField.MatchString(q.TimeField) || !esLogField.MatchString(q.Field) {
		return errors.New("请填写时间字段和匹配字段，可用点号指定嵌套字段")
	}
	if q.Start.IsZero() || q.End.IsZero() || !q.End.After(q.Start) || q.End.Sub(q.Start) > 24*time.Hour {
		return errors.New("结束时间须晚于开始时间，查询范围最长 24 小时")
	}
	if utf8.RuneCountInString(q.Keyword) > 256 || strings.IndexFunc(q.Keyword, unicode.IsControl) >= 0 {
		return errors.New("关键词最多 256 个字符，不能包含控制字符")
	}
	return nil
}

func esLogsHandler(h *hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if u := teamIdentity(r); u.Name == "" || u.Role != "admin" {
			fail(w, http.StatusForbidden, teamDenied)
			return
		}
		id := r.PathValue("id")
		src := h.get(id)
		if src == nil {
			fail(w, http.StatusNotFound, errors.New("连接已断开，请重新连接"))
			return
		}
		teamTarget(r, grantKey(src)[:12])
		if src.Info.Kind != "elasticsearch" || src.es == nil {
			fail(w, http.StatusBadRequest, errors.New("日志查询仅支持 Elasticsearch 连接"))
			return
		}
		var q esLogQuery
		if !decode(w, r, &q) {
			return
		}
		start := time.Now()
		data, err := queryESLogs(r.Context(), src, q)
		if h.get(id) != src {
			fail(w, http.StatusConflict, errors.New("连接已变更，已丢弃原查询结果"))
			return
		}
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		data.Elapsed = float64(time.Since(start).Microseconds()) / 1000
		respond(w, http.StatusOK, data)
	}
}

func queryESLogs(parent context.Context, src *source, q esLogQuery) (result, error) {
	var out result
	if err := q.validate(src.Info.Database); err != nil {
		return out, err
	}
	fields := []string{q.TimeField}
	if q.Field != q.TimeField {
		fields = append(fields, q.Field)
	}
	if q.Field != "message" && q.TimeField != "message" {
		fields = append(fields, "message")
	}
	filters := []any{map[string]any{"range": map[string]any{q.TimeField: map[string]time.Time{"gte": q.Start.UTC(), "lt": q.End.UTC()}}}}
	if phrase := strings.TrimSpace(q.Keyword); phrase != "" {
		filters = append(filters, map[string]any{"match_phrase": map[string]string{q.Field: phrase}})
	}
	body, err := json.Marshal(map[string]any{
		"size": esLogsLimit + 1, "timeout": "5s", "track_total_hits": false,
		"_source": fields, "sort": []map[string]string{{q.TimeField: "desc"}},
		"query": map[string]any{"bool": map[string]any{"filter": filters}},
	})
	if err != nil {
		return out, errors.New("日志查询参数无效")
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	raw, err := src.es.searchLogs(ctx, q.Index, body)
	if err != nil {
		return out, err
	}
	var page struct {
		TimedOut        *bool `json:"timed_out"`
		TerminatedEarly bool  `json:"terminated_early"`
		Shards          struct {
			Total      *int `json:"total"`
			Successful *int `json:"successful"`
			Failed     *int `json:"failed"`
		} `json:"_shards"`
		Hits struct {
			Rows []struct {
				Index  string         `json:"_index"`
				Source map[string]any `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&page) != nil || decoder.Decode(&struct{}{}) != io.EOF || page.Hits.Rows == nil {
		return out, errors.New("Elasticsearch 日志响应不完整")
	}
	sh := page.Shards
	if page.TimedOut == nil || *page.TimedOut || page.TerminatedEarly || sh.Failed == nil || *sh.Failed != 0 || sh.Total == nil || *sh.Total < 1 || sh.Successful == nil || *sh.Successful != *sh.Total {
		return out, errors.New("日志查询超时或分片响应不完整，已丢弃结果，请缩小范围并检查分片状态")
	}
	for _, name := range fields {
		out.Columns = append(out.Columns, field{Name: name, Type: "String"})
	}
	out.Rows = [][]any{}
	for _, hit := range page.Hits.Rows {
		if hit.Index != q.Index || hit.Source == nil {
			return result{}, errors.New("返回索引不匹配或无法读取日志原文，请选择具体索引并检查字段权限")
		}
		row := make([]any, len(fields))
		for i, name := range fields {
			row[i] = esLogValue(hit.Source, name)
		}
		if !out.add(row, esLogsLimit) {
			break
		}
	}
	return out, nil
}

// POST sends only the server-generated read-only search body. Keep keywords
// out of URLs and never follow redirects with a query or credentials.
func (e *esClient) searchLogs(ctx context.Context, index string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.base+"/"+index+"/_search?allow_partial_search_results=false", bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("无法创建日志查询请求")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if e.user != "" {
		req.SetBasicAuth(e.user, e.password)
	}
	client := *e.client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return nil, esConnectError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		switch resp.StatusCode {
		case http.StatusBadRequest:
			return nil, errors.New("日志查询失败，请检查时间字段映射和匹配字段类型")
		case http.StatusNotFound:
			return nil, errors.New("日志索引不存在或不可见")
		default:
			return nil, esConnectError(&esHTTPError{Status: resp.StatusCode})
		}
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, esLogsMaxBytes+1))
	if err != nil {
		return nil, errors.New("日志响应读取失败，请缩小查询范围后重试")
	}
	if len(raw) > esLogsMaxBytes {
		return nil, errors.New("日志响应超过 4 MiB，请缩小时间范围或增加关键词")
	}
	return raw, nil
}

// Project again locally: do not serialize the document, parent objects or
// sibling fields even if the broker ignores the source filter.
func esLogValue(src map[string]any, field string) any {
	for {
		v, ok := src[field]
		if ok {
			switch value := v.(type) {
			case string:
				if utf8.RuneCountInString(value) > esLogValueLimit {
					return string([]rune(value)[:esLogValueLimit]) + "…"
				}
				return value
			case json.Number, bool:
				return esText(value)
			default:
				return nil
			}
		}
		head, rest, nested := strings.Cut(field, ".")
		if !nested {
			return nil
		}
		src, _ = src[head].(map[string]any)
		field = rest
	}
}
