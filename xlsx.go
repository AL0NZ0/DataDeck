package main

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"strconv"
	"strings"
)

// Minimal .xlsx reader for asset imports. A full library is not worth another
// dependency: the format is a zip of XML, and imports only need the first
// worksheet's cell text. Formulas are ignored, the cached value is used.
type xlsxSheet struct {
	XMLName xml.Name `xml:"worksheet"`
	Rows    []struct {
		Cells []struct {
			Ref    string `xml:"r,attr"`
			Type   string `xml:"t,attr"`
			Value  string `xml:"v"`
			Inline struct {
				Text string   `xml:"t"`
				Runs []string `xml:"r>t"`
			} `xml:"is"`
		} `xml:"c"`
	} `xml:"sheetData>row"`
}

func readXLSX(data []byte) ([][]string, error) {
	if len(data) < 4 || !bytes.HasPrefix(data, []byte("PK")) {
		return nil, errors.New("文件不是有效的 xlsx")
	}
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, errors.New("xlsx 结构损坏，无法读取")
	}
	shared := []string{}
	sheetPath := ""
	for _, f := range zr.File {
		switch {
		case f.Name == "xl/sharedStrings.xml":
			shared, err = readSharedStrings(f)
			if err != nil {
				return nil, err
			}
		case strings.HasPrefix(f.Name, "xl/worksheets/sheet") && strings.HasSuffix(f.Name, ".xml"):
			if sheetPath == "" {
				sheetPath = f.Name
			}
		}
	}
	if sheetPath == "" {
		return nil, errors.New("xlsx 中没有工作表")
	}
	var sheet xlsxSheet
	if err = decodeZipXML(zr, sheetPath, &sheet); err != nil {
		return nil, errors.New("xlsx 工作表解析失败")
	}
	rows := make([][]string, 0, len(sheet.Rows))
	for _, r := range sheet.Rows {
		// A sparse sheet jumps columns; pad so field positions stay aligned.
		width := 0
		cells := make([]string, 0, len(r.Cells))
		for _, c := range r.Cells {
			col := columnIndex(c.Ref)
			for width < col {
				cells = append(cells, "")
				width++
			}
			value := c.Value
			if c.Type == "s" {
				if idx, conv := strconv.Atoi(c.Value); conv == nil && idx >= 0 && idx < len(shared) {
					value = shared[idx]
				}
			} else if c.Type == "inlineStr" {
				value = c.Inline.Text + strings.Join(c.Inline.Runs, "")
			}
			cells = append(cells, value)
			width++
		}
		rows = append(rows, cells)
	}
	return rows, nil
}

func readSharedStrings(f *zip.File) ([]string, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, errors.New("xlsx 共享字符串无法读取")
	}
	defer rc.Close()
	var doc struct {
		Items []struct {
			Text string   `xml:"t"`
			Runs []string `xml:"r>t"`
		} `xml:"si"`
	}
	if err = xml.NewDecoder(rc).Decode(&doc); err != nil {
		return nil, errors.New("xlsx 共享字符串解析失败")
	}
	out := make([]string, 0, len(doc.Items))
	for _, it := range doc.Items {
		out = append(out, it.Text+strings.Join(it.Runs, ""))
	}
	return out, nil
}

func decodeZipXML(zr *zip.Reader, name string, v any) error {
	for _, f := range zr.File {
		if f.Name != name {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		defer rc.Close()
		return xml.NewDecoder(rc).Decode(v)
	}
	return io.EOF
}

// columnIndex turns "C12" into a zero-based column index.
func columnIndex(ref string) int {
	col := 0
	for _, r := range ref {
		if r < 'A' || r > 'Z' {
			break
		}
		col = col*26 + int(r-'A'+1)
	}
	return col - 1
}
