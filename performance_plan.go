package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type planNode struct {
	Depth     int      `json:"depth"`
	Operation string   `json:"operation"`
	Relation  string   `json:"relation,omitempty"`
	Index     string   `json:"index,omitempty"`
	Rows      *float64 `json:"rows,omitempty"`
	Cost      *float64 `json:"cost,omitempty"`
	Notes     []string `json:"notes,omitempty"`
}

var planDenied = regexp.MustCompile(`(?i)\b(ANALYZE|ANALYSE|EXPLAIN|LOCK|FOR\s+SHARE|NEXTVAL|SETVAL|SET_CONFIG)\b`)
var unsafePlan = errors.New("仅支持单条 SELECT 或只读 WITH，请移除 EXPLAIN、锁定和写入子句")
var invalidPlan = errors.New("无法解析执行计划，请检查查询、数据库版本与权限")

const maxPlanNodes = 200

func (s *performanceService) explain(w http.ResponseWriter, r *http.Request) {
	src := s.h.get(r.PathValue("id"))
	if src == nil {
		fail(w, 404, errors.New("连接已断开"))
		return
	}
	var body struct {
		SQL string `json:"sql"`
	}
	if !decode(w, r, &body) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	nodes, err := explainQuery(ctx, src, body.SQL)
	if err != nil {
		fail(w, 400, err)
		return
	}
	if s.h.get(src.Info.ID) != src {
		fail(w, 409, errors.New("连接已断开"))
		return
	}
	respond(w, 200, nodes)
}

func explainQuery(ctx context.Context, src *source, query string) ([]planNode, error) {
	prefix := map[string]string{"sqlite": "EXPLAIN QUERY PLAN ", "postgres": "EXPLAIN (FORMAT JSON) ", "mysql": "EXPLAIN FORMAT=TRADITIONAL ", "clickhouse": "EXPLAIN "}[src.Info.Kind]
	if prefix == "" || !src.supportsDB("plan") {
		return nil, errors.New("此连接不支持 SQL 执行计划")
	}
	stmt := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	if len(stmt) > 32768 || forbiddenSQL.MatchString(stmt) {
		return nil, unsafePlan
	}
	stmt, err := trimSQLComments(stmt)
	if err != nil {
		return nil, unsafePlan
	}
	verb := strings.ToUpper(firstWord.FindString(stmt))
	if strings.Contains(stmt, ";") || (verb != "SELECT" && verb != "WITH") || planDenied.MatchString(stmt) {
		return nil, unsafePlan
	}
	if write, err := classifySQL(stmt); err != nil || write {
		return nil, unsafePlan
	}
	var nodes []planNode
	err = src.withWorkbenchRows(ctx, prefix+stmt, func(rows *sql.Rows) error {
		switch src.Info.Kind {
		case "postgres":
			var raw []byte
			if !rows.Next() || rows.Scan(&raw) != nil || len(raw) > 2<<20 {
				return invalidPlan
			}
			var doc []struct{ Plan pgPlan }
			if json.Unmarshal(raw, &doc) != nil || len(doc) != 1 {
				return invalidPlan
			}
			return doc[0].Plan.flatten(&nodes, 0)
		case "mysql":
			cols, err := rows.Columns()
			if err != nil {
				return err
			}
			fields := make([]sql.NullString, len(cols))
			dest := make([]any, len(cols))
			for i := range fields {
				dest[i] = &fields[i]
			}
			for rows.Next() {
				if rows.Scan(dest...) != nil || len(nodes) >= maxPlanNodes {
					return invalidPlan
				}
				row := map[string]string{}
				for i, col := range cols {
					row[strings.ToLower(col)] = fields[i].String
				}
				nodes = append(nodes, mysqlPlan(row))
			}
		case "sqlite":
			levels := map[int]int{}
			for rows.Next() {
				var id, parent, unused int
				var detail string
				if rows.Scan(&id, &parent, &unused, &detail) != nil || len(nodes) >= maxPlanNodes {
					return invalidPlan
				}
				node := sqlitePlan(detail)
				node.Depth = levels[parent]
				levels[id] = node.Depth + 1
				nodes = append(nodes, node)
			}
		case "clickhouse":
			// One text row per step, indented by depth. Lines are parsed
			// separately below so only structural fields leave the host.
			var lines []string
			for rows.Next() {
				var line string
				if rows.Scan(&line) != nil || len(line) > 4096 || len(lines) >= 2*maxPlanNodes {
					return invalidPlan
				}
				lines = append(lines, line)
			}
			if rows.Err() != nil {
				return rows.Err()
			}
			parsed, err := clickhousePlan(lines)
			if err != nil {
				return err
			}
			nodes = parsed
		}
		return rows.Err()
	})
	if err != nil || len(nodes) == 0 {
		if ctx.Err() != nil {
			return nil, errors.New("执行计划请求超时或已取消")
		}
		return nil, invalidPlan
	}
	return nodes, nil
}

// Whitelist structural fields only. Predicates, parameters, server messages,
// query text and raw plan documents are never returned or persisted.
type pgPlan struct {
	Operation string   `json:"Node Type"`
	Table     string   `json:"Relation Name"`
	Index     string   `json:"Index Name"`
	Rows      *float64 `json:"Plan Rows"`
	Cost      *float64 `json:"Total Cost"`
	Plans     []pgPlan
}

func (n pgPlan) flatten(out *[]planNode, depth int) error {
	if len(*out) >= maxPlanNodes || depth > 40 || n.Operation == "" {
		return invalidPlan
	}
	row := planNode{Depth: depth, Operation: n.Operation, Relation: n.Table, Index: n.Index, Rows: n.Rows, Cost: n.Cost}
	switch n.Operation {
	case "Seq Scan":
		row.Notes = []string{"顺序扫描"}
	case "Sort", "Incremental Sort":
		row.Notes = []string{"排序"}
	case "Nested Loop":
		row.Notes = []string{"检查外层估算行数"}
	}
	*out = append(*out, row)
	for _, child := range n.Plans {
		if err := child.flatten(out, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func mysqlPlan(row map[string]string) planNode {
	node := planNode{Operation: row["type"], Relation: row["table"], Index: row["key"]}
	if node.Operation == "" {
		node.Operation = row["select_type"]
	}
	if n, err := strconv.ParseUint(row["rows"], 10, 64); err == nil {
		v := float64(n)
		node.Rows = &v
	}
	switch node.Operation {
	case "ALL":
		node.Notes = append(node.Notes, "全表扫描")
	case "index":
		node.Notes = append(node.Notes, "全索引扫描")
	}
	if strings.Contains(row["extra"], "Using filesort") {
		node.Notes = append(node.Notes, "额外排序")
	}
	if strings.Contains(row["extra"], "Using temporary") {
		node.Notes = append(node.Notes, "临时表")
	}
	return node
}

var sqliteIndex = regexp.MustCompile(`\bUSING (?:COVERING )?INDEX ([A-Za-z_][A-Za-z0-9_]*)`)

func sqlitePlan(detail string) planNode {
	node := planNode{Operation: "其他"}
	words := strings.Fields(detail)
	if len(words) < 2 {
		return node
	}
	if words[0] == "SCAN" || words[0] == "SEARCH" {
		node.Operation = words[0]
		if liveName.MatchString(words[1]) {
			node.Relation = words[1]
		}
		if m := sqliteIndex.FindStringSubmatch(detail); len(m) > 0 {
			node.Index = m[1]
		}
		if strings.Contains(detail, "USING INTEGER PRIMARY KEY") {
			node.Index = "PRIMARY KEY"
		}
		if words[0] == "SCAN" {
			node.Notes = []string{"扫描"}
		}
	} else if strings.HasPrefix(detail, "USE TEMP B-TREE") {
		node.Operation = "TEMP B-TREE"
		node.Notes = []string{"临时排序或分组"}
	}
	return node
}

// ClickHouse renders EXPLAIN as an indented text tree (two spaces per level in
// 25.x). Step descriptions may carry expressions and predicate literals, so
// only the leading step keyword and, for MergeTree reads, the relation name
// survive. Everything else stays on the server, matching the whitelist used by
// the PostgreSQL and MySQL parsers.
var clickHousePlanWord = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]{0,63}`)
var clickHousePlanRelation = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

func clickhousePlan(lines []string) ([]planNode, error) {
	nodes := []planNode{}
	var indents []int
	for _, raw := range lines {
		line := strings.TrimRight(raw, " \r\t")
		if strings.TrimSpace(line) == "" {
			continue
		}
		if len(nodes) >= maxPlanNodes {
			return nil, invalidPlan
		}
		// Track the stack of observed indentation widths instead of assuming a
		// fixed number of spaces per level.
		indent := len(line) - len(strings.TrimLeft(line, " \t"))
		for len(indents) > 0 && indent <= indents[len(indents)-1] {
			indents = indents[:len(indents)-1]
		}
		if len(indents) >= 40 {
			return nil, invalidPlan
		}
		depth := len(indents)
		indents = append(indents, indent)
		text := strings.TrimSpace(line)
		word := clickHousePlanWord.FindString(text)
		if word == "" {
			return nil, invalidPlan
		}
		node := planNode{Depth: depth, Operation: word}
		if word == "ReadFromMergeTree" {
			rest := strings.TrimSpace(text[len(word):])
			if len(rest) >= 2 && rest[0] == '(' && rest[len(rest)-1] == ')' {
				name := strings.TrimSpace(rest[1 : len(rest)-1])
				if len(name) <= 128 && clickHousePlanRelation.MatchString(name) {
					node.Relation = name
				}
			}
		}
		nodes = append(nodes, node)
	}
	if len(nodes) == 0 {
		return nil, invalidPlan
	}
	return nodes, nil
}
