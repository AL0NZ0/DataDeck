package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func workloadRequest(path, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "http://localhost:7788/api/"+path, strings.NewReader(body))
	r.Header.Set("X-DataDeck", "1")
	return r
}

type streamRecorder struct {
	*httptest.ResponseRecorder
	deadline         time.Time
	maxWrite, writes int
	onWrite          func() error
}

func (w *streamRecorder) SetWriteDeadline(d time.Time) error { w.deadline = d; return nil }
func (w *streamRecorder) Write(p []byte) (int, error) {
	w.writes++
	w.maxWrite = max(w.maxWrite, len(p))
	if w.onWrite != nil {
		if err := w.onWrite(); err != nil {
			return 0, err
		}
	}
	return w.ResponseRecorder.Write(p)
}

type stalledResponse struct {
	*httptest.ResponseRecorder
	conn    net.Conn
	timeout time.Duration
	err     error
}

func (w *stalledResponse) SetWriteDeadline(d time.Time) error {
	w.timeout = time.Until(d)
	// Exercise a real blocked socket without waiting the production interval.
	return w.conn.SetWriteDeadline(time.Now().Add(40 * time.Millisecond))
}

func (w *stalledResponse) Write(p []byte) (int, error) {
	n, err := w.conn.Write(p)
	w.err = err
	return n, err
}

func TestWorkloadStalledReader(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	api := handler(h)
	for path, body := range map[string]string{"query": `{"source":"shop_demo","text":"SELECT 1"}`, "export": `{"source":"shop_demo","table":"orders"}`} {
		conn, client := net.Pipe()
		if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		w := &stalledResponse{ResponseRecorder: httptest.NewRecorder(), conn: conn}
		api.ServeHTTP(w, workloadRequest(path, body))
		conn.Close()
		client.Close()
		var timeout net.Error
		if !errors.As(w.err, &timeout) || !timeout.Timeout() || w.timeout <= 0 || w.timeout > responseTimeout || h.workload.queries.Load() != 0 || h.workload.exports.Load() != 0 {
			t.Fatalf("%s stalled reader: deadline=%v, err=%v", path, w.timeout, w.err)
		}
	}
}

func TestWorkloadLimitsUntilBodySent(t *testing.T) {
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	api := handler(h)
	q := `{"source":"shop_demo","text":"SELECT 1"}`
	e := `{"source":"shop_demo","table":"orders"}`
	release := make(chan struct{})
	waiting := make(chan bool, maxActiveQueries+maxActiveExports)
	var wg sync.WaitGroup
	finish := sync.OnceFunc(func() { close(release); wg.Wait() })
	defer finish()
	block := func(path, body string) {
		wg.Go(func() {
			writer := &streamRecorder{ResponseRecorder: httptest.NewRecorder()}
			writer.onWrite = func() error {
				waiting <- true
				<-release
				return io.ErrClosedPipe
			}
			api.ServeHTTP(writer, workloadRequest(path, body))
			if writer.deadline.IsZero() || writer.writes != 1 || writer.maxWrite > responseChunk {
				t.Errorf("%s: deadline=%v writes=%d largest=%d", path, writer.deadline, writer.writes, writer.maxWrite)
			}
		})
	}
	for range maxActiveQueries {
		block("query", q)
	}
	block("export", e)
	for range cap(waiting) {
		select {
		case <-waiting:
		case <-time.After(5 * time.Second):
			t.Fatal("responses did not reach first write")
		}
	}
	if h.workload.queries.Load() != maxActiveQueries || h.workload.exports.Load() != maxActiveExports || h.get("shop_demo").db.Stats().InUse != 0 {
		t.Fatal("limits were released early or a slow client held DB resources")
	}
	call := func(path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		api.ServeHTTP(w, workloadRequest(path, body))
		return w
	}
	for path, body := range map[string]string{"query": q, "export": e} {
		if w := call(path, body); w.Code != 429 || w.Header().Get("Retry-After") == "" || !json.Valid(w.Body.Bytes()) {
			t.Fatalf("overload %s: %d", path, w.Code)
		}
	}
	r := workloadRequest("sources", "")
	r.Method = http.MethodGet
	healthy := httptest.NewRecorder()
	api.ServeHTTP(healthy, r)
	if healthy.Code != 200 || h.workload.rejected.Load() != 2 {
		t.Fatal("unrelated requests blocked or rejections not counted")
	}
	finish()
	if h.workload.queries.Load() != 0 || h.workload.exports.Load() != 0 {
		t.Fatal("write failure leaked slots")
	}
	if call("query", q).Code != 200 || call("export", e).Code != 200 {
		t.Fatal("could not query or export after overload")
	}
}

func TestQueryResultStreaming(t *testing.T) {
	res := result{Columns: []field{{Name: "sample", Type: "String"}}, Token: "fixture", KafkaTopic: &kafkaTarget{Partitions: 2}, Elapsed: 0.25}
	for _, value := range []any{nil, false, math.NaN(), float32(math.Inf(1)), uint64(math.MaxUint64), []byte{255}, []string{"one", "two"}, map[string]any{"p": 1}, strings.Repeat("字<&", 30000)} {
		if !res.add([]any{value}, 20) {
			t.Fatal("unexpected truncation")
		}
	}
	if res.Rows[4][0] != "18446744073709551615" || res.Rows[5][0] != "base64:/w==" {
		t.Fatal("integer or byte conversion changed")
	}
	w := &streamRecorder{ResponseRecorder: httptest.NewRecorder()}
	writeQueryResult(t.Context(), &auditWriter{ResponseWriter: w}, &res)
	expected, err := json.Marshal(res)
	var a, b any
	if err != nil || json.Unmarshal(w.Body.Bytes(), &a) != nil || json.Unmarshal(expected, &b) != nil || !reflect.DeepEqual(a, b) {
		t.Fatal("streamed response changed the JSON contract")
	}
	if w.writes < 2 || w.maxWrite > responseChunk || w.deadline.IsZero() || w.Body.Len() > res.bytes {
		t.Fatalf("stream %d writes, max %d, deadline %v, size %d/%d", w.writes, w.maxWrite, w.deadline, w.Body.Len(), res.bytes)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	partial := &streamRecorder{ResponseRecorder: httptest.NewRecorder(), onWrite: func() error { cancel(); return nil }}
	writeQueryResult(ctx, partial, &res)
	if partial.writes != 1 || json.Valid(partial.Body.Bytes()) {
		t.Fatal("cancelled query continued sending")
	}
}

func TestQueryBudgetBeforeExpansion(t *testing.T) {
	var dest any
	left := 8
	cell := resultCell{dest: &dest, remaining: &left}
	if !errors.Is(cell.Scan([]byte("more than eight bytes")), errResultCell) || dest != nil {
		t.Fatal("oversized BLOB was copied")
	}
	if cell.Scan([]byte("12345")) != nil || !errors.Is(cell.Scan("1234"), errResultCell) {
		t.Fatal("aggregate scan limit ignored")
	}
	recursive := make([]any, 1)
	recursive[0] = recursive
	large := strings.Repeat("&", maxResultBytes/6+1)
	for _, v := range []any{large, bytes.Repeat([]byte{255}, maxResultBytes*3/4), []string{large}, recursive, make(chan int)} {
		var res result
		if !res.add([]any{"first"}, 2) || res.add([]any{v}, 2) || !res.Truncated || len(res.Rows) != 1 || res.bytes > maxResultBytes {
			t.Fatalf("unbounded or invalid %T accepted", v)
		}
	}
	out := kafkaResult([]string{"detail"}, nil, [][]any{{"short"}, {large}})
	if !out.Truncated || len(out.Rows) != 1 {
		t.Fatal("Kafka bypassed the common result budget")
	}
	h, err := newHub()
	if err != nil {
		t.Fatal(err)
	}
	defer h.close()
	api := handler(h)
	w := httptest.NewRecorder()
	api.ServeHTTP(w, workloadRequest("query", `{"source":"shop_demo","text":"SELECT zeroblob(9000000)"}`))
	if w.Code != 400 || !strings.Contains(w.Body.String(), "8 MiB") || h.workload.queries.Load() != 0 {
		t.Fatalf("oversized SQL cell: status %d", w.Code)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := workloadRequest("query", `{"source":"shop_demo","text":"SELECT 1"}`).WithContext(ctx)
	api.ServeHTTP(httptest.NewRecorder(), req)
	if h.workload.queries.Load() != 0 || !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("cancelled query held its slot")
	}
}
