package main

import (
	"archive/zip"
	"bytes"
	"crypto/rand"
	"encoding/csv"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

var invalidSheet = errors.New("请使用模板格式的 UTF-8 CSV 或标准 Excel XLSX，首张工作表只允许文本和数字")
var profileColumns = []string{"连接名称", "引擎", "环境", "主机", "端口", "数据库", "用户名", "TLS", "业务系统", "项目", "负责人", "标签", "备注"}

func parseProfiles(raw []byte) ([]profile, error) {
	var rows [][]string
	var err error
	if bytes.HasPrefix(raw, []byte("PK")) {
		rows, err = readProfileSheet(raw)
	} else if utf8.Valid(raw) {
		rows, err = csv.NewReader(bytes.NewReader(bytes.TrimPrefix(raw, []byte{239, 187, 191}))).ReadAll()
	}
	if err != nil || len(rows) < 2 || !slices.Equal(rows[0], profileColumns) {
		return nil, invalidSheet
	}
	var profiles []profile
	for i, row := range rows[1:] {
		if len(row) != len(profileColumns) {
			return nil, invalidSheet
		}
		for k := range row {
			row[k] = strings.TrimSpace(row[k])
		}
		if strings.Join(row, "") == "" {
			continue
		}
		port, _ := strconv.Atoi(row[4])
		kind := strings.ToLower(row[1])
		if kind == "postgresql" {
			kind = "postgres"
		}
		if kind == "kafka" && row[6] != "" {
			return nil, fmt.Errorf("第 %d 行：Kafka 导入不指定 SASL，请留空用户名，导入后编辑认证方式和账号", i+2)
		}
		p := profile{config: config{Name: row[0], Kind: kind, Host: row[3], Port: port, Database: row[5], User: row[6], TLS: true},
			Environment: map[string]string{"生产": "prod", "预发": "stage", "测试": "test", "开发": "dev"}[row[2]],
			Business:    row[8], Project: row[9], Owner: row[10], Tags: row[11], Note: row[12]}
		switch strings.ToLower(row[7]) {
		case "是", "true", "1", "":
		case "否", "false", "0":
			p.TLS = false
		default:
			return nil, fmt.Errorf("第 %d 行的 TLS 需填是或否", i+2)
		}
		if err = p.validate(); err != nil {
			return nil, fmt.Errorf("第 %d 行：%w", i+2, err)
		}
		profiles = append(profiles, p)
	}
	if len(profiles) == 0 || len(profiles) > profileLimit {
		return nil, errors.New("一次需导入 1 至 200 条资产")
	}
	return profiles, nil
}

// Both preview and commit validate the same bytes. No existing asset is
// modified and the operation cannot set passwords or initiate any connection.
func (r *profileRegistry) importProfiles(rows []profile, apply bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.records)+len(rows) > profileLimit {
		return errors.New("导入后资产总数超过 200")
	}
	next := slices.Clone(r.records)
	for i, p := range rows {
		p.ID = rand.Text()
		if r.conflict(next, p) {
			return fmt.Errorf("第 %d 条资产与现有连接或清单内其他资产重名", i+1)
		}
		next = append(next, p)
	}
	if !apply {
		return nil
	}
	return r.commit(next)
}

type excelText struct {
	Text  string   `xml:"t"`
	Parts []string `xml:"r>t"`
}

func (x excelText) value() string { return x.Text + strings.Join(x.Parts, "") }

// Restrict XLSX to a small, fixed-width template. Never evaluate formulas,
// extract files to disk or follow external relationships.
func readProfileSheet(raw []byte) ([][]string, error) {
	archive, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil || len(archive.File) > 128 {
		return nil, invalidSheet
	}
	parts := map[string]*zip.File{}
	for _, f := range archive.File {
		parts[f.Name] = f
	}
	decodePart := func(name string, out any) error {
		part := parts[name]
		if part == nil || part.UncompressedSize64 > 2<<20 {
			return invalidSheet
		}
		rd, err := part.Open()
		if err != nil {
			return invalidSheet
		}
		defer rd.Close()
		return xml.NewDecoder(io.LimitReader(rd, 2<<20)).Decode(out)
	}
	var book struct {
		Sheets []struct {
			ID string `xml:"id,attr"`
		} `xml:"sheets>sheet"`
	}
	var links struct {
		Items []struct {
			ID     string `xml:"Id,attr"`
			Target string `xml:"Target,attr"`
		} `xml:"Relationship"`
	}
	if decodePart("xl/workbook.xml", &book) != nil || len(book.Sheets) == 0 || decodePart("xl/_rels/workbook.xml.rels", &links) != nil {
		return nil, invalidSheet
	}
	name := ""
	for _, item := range links.Items {
		if item.ID == book.Sheets[0].ID {
			name = path.Join("xl", item.Target)
			if strings.HasPrefix(item.Target, "/") {
				name = path.Clean(item.Target)[1:]
			}
			break
		}
	}
	if !strings.HasPrefix(name, "xl/worksheets/") {
		return nil, invalidSheet
	}
	var pool struct {
		Strings []excelText `xml:"si"`
	}
	if parts["xl/sharedStrings.xml"] != nil && decodePart("xl/sharedStrings.xml", &pool) != nil {
		return nil, invalidSheet
	}
	var sheet struct {
		Rows []struct {
			Cells []struct {
				Ref     string    `xml:"r,attr"`
				Type    string    `xml:"t,attr"`
				Raw     string    `xml:"v"`
				Inline  excelText `xml:"is"`
				Formula *string   `xml:"f"`
			} `xml:"c"`
		} `xml:"sheetData>row"`
	}
	if decodePart(name, &sheet) != nil || len(sheet.Rows) > profileLimit+1 {
		return nil, invalidSheet
	}
	var rows [][]string
	for i := range pool.Strings {
		text := pool.Strings[i].value()
		if len(text) > 1024 {
			return nil, invalidSheet
		}
		pool.Strings[i] = excelText{Text: text}
	}
	for _, row := range sheet.Rows {
		values := make([]string, len(profileColumns))
		prev := -1
		for _, c := range row.Cells {
			if c.Formula != nil || len(c.Ref) < 2 {
				return nil, invalidSheet
			}
			if _, err := strconv.Atoi(c.Ref[1:]); err != nil {
				return nil, invalidSheet
			}
			col := int(c.Ref[0]) - 'A'
			if col <= prev || col >= len(values) {
				return nil, invalidSheet
			}
			prev = col
			switch c.Type {
			case "s":
				i, err := strconv.Atoi(c.Raw)
				if err != nil || i < 0 || i >= len(pool.Strings) {
					return nil, invalidSheet
				}
				values[col] = pool.Strings[i].Text
			case "inlineStr":
				values[col] = c.Inline.value()
			case "", "n", "str", "b":
				values[col] = c.Raw
			default:
				return nil, invalidSheet
			}
		}
		rows = append(rows, values)
	}
	return rows, nil
}
