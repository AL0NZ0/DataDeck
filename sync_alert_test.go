package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const demoHook = dingTalkEndpoint + "?access_token=mock_token"

type alertMock func(*http.Request) (*http.Response, error)

func (f alertMock) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func mockResponse(status int, raw string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(raw)), Header: make(http.Header)}, nil
}

func setAlertEnv(t *testing.T, hook, secret, keyword string) {
	t.Helper()
	t.Setenv("DATADECK_DINGTALK_WEBHOOK", hook)
	t.Setenv("DATADECK_DINGTALK_SECRET", secret)
	t.Setenv("DATADECK_DINGTALK_KEYWORD", keyword)
}

func fakeAlert() syncAlert {
	return syncAlert{JobID: rand.Text(), Category: "临时故障重试耗尽", Attempts: 3, At: time.Unix(1730000000, 0).UTC()}
}

func mockDingTalk(t *testing.T, transport alertMock) *dingTalkNotifier {
	t.Helper()
	setAlertEnv(t, demoHook, "mock_secret", "值班")
	notifier, msg := newSyncNotifier()
	if notifier == nil || msg != "" {
		t.Fatalf("invalid notifier config: %s", msg)
	}
	n := notifier.(*dingTalkNotifier)
	n.client.Transport = transport
	n.now = func() time.Time { return time.UnixMilli(1742000123456) }
	return n
}

func TestDingTalkConfiguration(t *testing.T) {
	setAlertEnv(t, "", "", "")
	if n, msg := newSyncNotifier(); n != nil || msg != "" {
		t.Fatal("expected alerts disabled")
	}
	for _, hook := range []string{
		"", dingTalkEndpoint + "?access_token=",
		strings.Replace(demoHook, "https", "http", 1),
		strings.Replace(demoHook, ".com/", ".com.example/", 1),
		strings.Replace(demoHook, ".com/", ".com:443/", 1),
		strings.Replace(demoHook, ".com/", ".com@example.org/", 1),
		strings.Replace(demoHook, "/send", "/other", 1),
		demoHook + "#fragment", demoHook + "&sign=x", demoHook + "&access_token=extra", demoHook + "%0A",
	} {
		setAlertEnv(t, hook, "mock_secret", "值班")
		n, msg := newSyncNotifier()
		if n != nil || msg == "" || strings.Contains(msg, "mock_") {
			t.Fatal("unsafe webhook accepted or exposed")
		}
	}
	for _, kw := range []string{"mock_token", "mock_secret", "web\nmessage", "https://example.org"} {
		setAlertEnv(t, demoHook, "mock_secret", kw)
		if n, msg := newSyncNotifier(); n != nil || msg == "" || strings.Contains(msg, kw) {
			t.Fatal("unexpected keyword validation")
		}
	}
}

func TestDingTalkTextAndSignature(t *testing.T) {
	a := fakeAlert()
	n := mockDingTalk(t, func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodPost || req.URL.Scheme+"://"+req.URL.Host+req.URL.Path != dingTalkEndpoint ||
			req.Header.Get("Content-Type") != "application/json; charset=utf-8" {
			t.Fatal("wrong method, origin or content type")
		}
		// Independent test vector for a synthetic key, not a real webhook.
		const expected = "access_token=mock_token&sign=%2FaZoHrEz5VGa30KiZQXpAsth%2F2AMKQIlCXZxKPOJbmw%3D&timestamp=1742000123456"
		if req.URL.RawQuery != expected {
			t.Fatal("unexpected signature or escaping")
		}
		if _, ok := req.Context().Deadline(); !ok {
			t.Fatal("request has no deadline")
		}
		var payload struct {
			Type string `json:"msgtype"`
			Text struct {
				Content string `json:"content"`
			} `json:"text"`
		}
		decoder := json.NewDecoder(req.Body)
		decoder.DisallowUnknownFields()
		if decoder.Decode(&payload) != nil || payload.Type != "text" {
			t.Fatal("invalid text request")
		}
		want := "【值班】DataDeck 同步告警\n任务 ID " + a.JobID + "\n故障类别 临时故障重试耗尽\n尝试次数 3\n发生时间 " + a.At.Format(time.RFC3339)
		if payload.Text.Content != want {
			t.Fatal("unexpected alert content")
		}
		return mockResponse(200, `{"errcode":0,"errmsg":"ok"}`)
	})
	if err := n.Notify(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	setAlertEnv(t, demoHook, "", "")
	plain, msg := newSyncNotifier()
	if msg != "" || plain == nil {
		t.Fatal(msg)
	}
	p := plain.(*dingTalkNotifier)
	p.client.Transport = alertMock(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() != demoHook {
			t.Fatal("unexpected signing parameters")
		}
		return mockResponse(200, `{"errcode":0}`)
	})
	if err := plain.Notify(context.Background(), a); err != nil {
		t.Fatal(err)
	}
}

func TestDingTalkRedaction(t *testing.T) {
	for _, tc := range []struct {
		status        int
		raw, expected string
	}{
		{0, "", "请求失败"},
		{http.StatusTemporaryRedirect, "", "307"},
		{http.StatusBadGateway, `{"errcode":0}`, "502"},
		{200, `{"errcode":310000,"errmsg":"mock_secret, mock_token"}`, "310000"},
		{200, `{"errcode":null}`, "回执无效"}, {200, `{"errmsg":"ok"}`, "回执无效"},
		{200, `{"errcode":0}no`, "回执无效"}, {200, "mock_token", "回执无效"},
		{200, `{"errcode":0}` + strings.Repeat(" ", 4096), "回执无效"},
	} {
		calls := 0
		n := mockDingTalk(t, func(req *http.Request) (*http.Response, error) {
			calls++
			if tc.status == 0 {
				return nil, errors.New("mock_secret " + req.URL.String())
			}
			resp, _ := mockResponse(tc.status, tc.raw)
			if tc.status == 307 {
				resp.Header.Set("Location", "https://example.org/other")
			}
			return resp, nil
		})
		err := n.Notify(context.Background(), fakeAlert())
		if calls != 1 || err == nil || !strings.Contains(err.Error(), tc.expected) || strings.Contains(err.Error(), "mock_") || strings.Contains(err.Error(), "sign=") {
			t.Fatal("unredacted or missing error, or redirect was followed")
		}
	}
}

func TestDingTalkLimits(t *testing.T) {
	var calls atomic.Int32
	n := mockDingTalk(t, func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return mockResponse(200, `{"errcode":0}`)
	})
	bad := fakeAlert()
	bad.Category = "private SQL details"
	if err := n.Notify(context.Background(), bad); err == nil {
		t.Fatal("unchecked category sent")
	}
	bad = fakeAlert()
	bad.JobID = "private\nname"
	if err := n.Notify(context.Background(), bad); err == nil {
		t.Fatal("unchecked job ID sent")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := n.Notify(ctx, fakeAlert()); !errors.Is(err, context.Canceled) || calls.Load() != 0 {
		t.Fatal("sent invalid or canceled alert")
	}
	var wg sync.WaitGroup
	var rejected atomic.Int32
	for range 25 {
		wg.Go(func() {
			if err := n.Notify(context.Background(), fakeAlert()); err != nil {
				rejected.Add(1)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 20 || rejected.Load() != 5 {
		t.Fatal("concurrent notification rate exceeded")
	}
	later := n.now().Add(time.Minute)
	n.now = func() time.Time { return later }
	if err := n.Notify(context.Background(), fakeAlert()); err != nil || calls.Load() != 21 {
		t.Fatal("limit did not reset")
	}
}
