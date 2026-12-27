package main

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"
)

const esDiagnosticLimit = 200

// Use a fixed field list rather than exposing addresses, JVM arguments,
// node attributes, file paths or the exception text returned by Elasticsearch.
const esNodeCountersPath = "/_nodes/stats/jvm,fs?filter_path=_nodes.total,_nodes.successful,_nodes.failed,nodes.*.name,nodes.*.jvm.mem.heap_used_in_bytes,nodes.*.jvm.mem.heap_max_in_bytes,nodes.*.fs.total.total_in_bytes,nodes.*.fs.total.available_in_bytes"

type esDiagnosticNode struct {
	Name string `json:"name"`
	JVM  struct {
		Mem struct {
			Used *int64 `json:"heap_used_in_bytes"`
			Max  *int64 `json:"heap_max_in_bytes"`
		} `json:"mem"`
	} `json:"jvm"`
	FS struct {
		Total struct {
			Total     *int64 `json:"total_in_bytes"`
			Available *int64 `json:"available_in_bytes"`
		} `json:"total"`
	} `json:"fs"`
}

func (node esDiagnosticNode) reading() scopeReading {
	r := scopeReading{Values: map[string]float64{}}
	fs, heap := node.FS.Total, node.JVM.Mem
	if fs.Total != nil && fs.Available != nil && *fs.Total > 0 && *fs.Available >= 0 && *fs.Available <= *fs.Total {
		r.Values["nodeDiskUsedPercent"] = 100 * float64(*fs.Total-*fs.Available) / float64(*fs.Total)
	}
	if heap.Max != nil && heap.Used != nil && *heap.Max > 0 && *heap.Used >= 0 && *heap.Used <= *heap.Max {
		r.Values["nodeJvmHeapUsedPercent"] = 100 * float64(*heap.Used) / float64(*heap.Max)
	}
	if len(r.Values) != 2 {
		r.Issue = "节点磁盘或 JVM 统计缺失或无效，请检查节点状态和监控权限"
	}
	return r
}

func esDiagnosticGET(ctx context.Context, c *esClient, path string, out any) error {
	err := c.do(ctx, path, out)
	if err == nil {
		return nil
	}
	var status *esHTTPError
	switch {
	case errors.As(err, &status):
		// Do not include server-provided error details (may echo a URL).
		return esConnectError(status)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return errors.New("Elasticsearch 诊断采集超时或已取消")
	default:
		return errors.New("无法读取 Elasticsearch 诊断数据，请核对连接、索引范围和响应大小")
	}
}

func esDiagnosticNodes(ctx context.Context, c *esClient) (map[string]esDiagnosticNode, error) {
	var r struct {
		Summary struct {
			Total      *int `json:"total"`
			Successful *int `json:"successful"`
			Failed     *int `json:"failed"`
		} `json:"_nodes"`
		Nodes map[string]esDiagnosticNode `json:"nodes"`
	}
	if err := esDiagnosticGET(ctx, c, esNodeCountersPath, &r); err != nil {
		return nil, err
	}
	n := r.Summary
	// An incomplete set can make a duplicate name look like a unique match.
	if n.Total == nil || n.Successful == nil || n.Failed == nil || *n.Failed != 0 || *n.Total != len(r.Nodes) || *n.Successful != len(r.Nodes) || len(r.Nodes) == 0 {
		return nil, errors.New("Elasticsearch 节点统计不完整，请检查节点状态和监控权限")
	}
	for id, node := range r.Nodes {
		if id == "" || node.Name == "" {
			return nil, errors.New("Elasticsearch 节点标识不完整")
		}
	}
	return r.Nodes, nil
}

// All rules share a single bounded stats response. Match locally, without
// passing user-supplied names to Elasticsearch's wildcard/node selector.
func esScopeSamples(ctx context.Context, src *source, scopes []alertScope) map[alertScope]scopeReading {
	if src == nil || src.es == nil || len(scopes) == 0 || ctx.Err() != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	nodes, err := esDiagnosticNodes(ctx, src.es)
	out := make(map[alertScope]scopeReading, len(scopes))
	for _, a := range scopes {
		if err != nil {
			out[a] = scopeReading{Issue: err.Error()}
			continue
		}
		var found esDiagnosticNode
		matches := 0
		for id, node := range nodes {
			if id == a.Node || node.Name == a.Node {
				found = node
				matches++
			}
		}
		if matches == 1 {
			out[a] = found.reading()
		} else {
			out[a] = scopeReading{Issue: "找不到唯一的 Elasticsearch 节点，请核对节点 ID 或名称"}
		}
	}
	return out
}

func diagnosticES(ctx context.Context, src *source, view string) (result, error) {
	out := result{Columns: []field{}, Rows: [][]any{}}
	if src == nil || src.es == nil {
		return out, errors.New("Elasticsearch 连接不可用")
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	pattern := strings.TrimSpace(src.Info.Database)
	suffix := ""
	if pattern != "" {
		if err := validElasticsearchIndex(pattern); err != nil {
			return out, err
		}
		suffix = "/" + pattern
	}
	switch view {
	case "nodes":
		nodes, err := esDiagnosticNodes(ctx, src.es)
		if err != nil {
			return out, err
		}
		ids := make([]string, 0, len(nodes))
		for id := range nodes {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		out.Columns = esFields([]string{"node_id", "name", "disk_used_percent", "heap_used_percent", "disk_available_bytes", "heap_used_bytes", "heap_max_bytes"}, []string{"String", "String", "Float64", "Float64", "Int64", "Int64", "Int64"})
		for _, id := range ids {
			node := nodes[id]
			values := node.reading().Values
			var disk, heap, available, used, maxHeap any
			if v, ok := values["nodeDiskUsedPercent"]; ok {
				disk, available = v, *node.FS.Total.Available
			}
			if v, ok := values["nodeJvmHeapUsedPercent"]; ok {
				heap, used, maxHeap = v, *node.JVM.Mem.Used, *node.JVM.Mem.Max
			}
			if !out.add([]any{id, node.Name, disk, heap, available, used, maxHeap}, esDiagnosticLimit) {
				break
			}
		}
	case "shards":
		var shards []struct {
			Index  string `json:"index"`
			Shard  string `json:"shard"`
			Role   string `json:"prirep"`
			State  string `json:"state"`
			Reason string `json:"unassigned.reason"`
		}
		if err := esDiagnosticGET(ctx, src.es, "/_cat/shards"+suffix+"?format=json&h=index,shard,prirep,state,unassigned.reason", &shards); err != nil {
			return out, err
		}
		if shards == nil {
			return out, errors.New("Elasticsearch 分片列表不可用")
		}
		out.Columns = esFields([]string{"index", "shard", "role", "state", "unassigned_reason"}, []string{"String", "Int64", "String", "String", "String"})
		// Show unavailable primaries before replica and relocation activity.
		sort.SliceStable(shards, func(i, j int) bool {
			a, b := shards[i], shards[j]
			if a.State != b.State {
				return a.State > b.State
			}
			if a.Role != b.Role {
				return a.Role < b.Role
			}
			return a.Index < b.Index
		})
		for _, sh := range shards {
			if !esVisibleIndex(sh.Index, pattern) || sh.State == "STARTED" {
				continue
			}
			id, err := strconv.ParseInt(sh.Shard, 10, 64)
			if err != nil || id < 0 || sh.Index == "" || sh.State == "" || sh.Role != "p" && sh.Role != "r" {
				return out, errors.New("Elasticsearch 分片状态不完整")
			}
			if !out.add([]any{sh.Index, id, sh.Role, sh.State, sh.Reason}, esDiagnosticLimit) {
				break
			}
		}
	case "capacity":
		var indices []struct {
			Index   string `json:"index"`
			Health  string `json:"health"`
			Status  string `json:"status"`
			Size    string `json:"store.size"`
			Primary string `json:"pri.store.size"`
			Docs    string `json:"docs.count"`
		}
		if err := esDiagnosticGET(ctx, src.es, "/_cat/indices"+suffix+"?format=json&bytes=b&h=index,health,status,docs.count,store.size,pri.store.size", &indices); err != nil {
			return out, err
		}
		if indices == nil {
			return out, errors.New("Elasticsearch 索引容量列表不可用")
		}
		out.Columns = esFields([]string{"index", "store_bytes", "primary_store_bytes", "docs", "health", "status"}, []string{"String", "Int64", "Int64", "Int64", "String", "String"})
		sort.Slice(indices, func(i, j int) bool {
			a, b := esCATCount(indices[i].Size), esCATCount(indices[j].Size)
			if a != b {
				return a > b
			}
			return indices[i].Index < indices[j].Index
		})
		for _, idx := range indices {
			if idx.Index == "" || !esVisibleIndex(idx.Index, pattern) {
				continue
			}
			if !out.add([]any{idx.Index, esCATCount(idx.Size).cell(), esCATCount(idx.Primary).cell(), esCATCount(idx.Docs).cell(), idx.Health, idx.Status}, esDiagnosticLimit) {
				break
			}
		}
	default:
		return out, errors.New("不支持的 Elasticsearch 诊断视图")
	}
	return out, nil
}

// CAT returns byte and document counters as strings. Preserve unavailable
// data instead of displaying a fabricated zero for closed indices.
type esCATNumber int64

func esCATCount(raw string) esCATNumber {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		return -1
	}
	return esCATNumber(n)
}

func (n esCATNumber) cell() any {
	if n < 0 {
		return nil
	}
	return int64(n)
}
