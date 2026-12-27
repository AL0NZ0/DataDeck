package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Keep this message independent of jobData and syncRecord. Connection names,
// tables, SQL, row contents and error details must stay on the local machine.
type syncAlert struct {
	JobID    string
	Category string
	Attempts int
	At       time.Time
}

type syncNotifier interface {
	Notify(context.Context, syncAlert) error
}

const dingTalkEndpoint = "https://oapi.dingtalk.com/robot/send"

var (
	dingToken     = regexp.MustCompile(`^[A-Za-z0-9_.~-]+$`)
	dingMessageID = regexp.MustCompile(`^[A-Z2-7]{26,64}$`) // crypto/rand.Text
	dingKeyword   = regexp.MustCompile(`^[\p{L}\p{N}_ -]{1,64}$`)
)

type dingTalkNotifier struct {
	token, secret, keyword string
	client                 http.Client
	now                    func() time.Time
	mu                     sync.Mutex
	recent                 []time.Time
}

// Only the database alert worker retries. The other users of the shared
// notifier still make a single attempt and receive the same safe messages.
type dingFailure struct {
	message                   string
	local, temporary, unknown bool
	wait                      time.Duration
}

func (e *dingFailure) Error() string { return e.message }

func dingRetryAfter(value string, now time.Time) time.Duration {
	if seconds, err := strconv.ParseUint(value, 10, 32); err == nil {
		return time.Duration(seconds) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil && date.After(now) {
		return date.Sub(now)
	}
	return 0
}

func newSyncNotifier() (syncNotifier, string) {
	hook := strings.TrimSpace(os.Getenv("DATADECK_DINGTALK_WEBHOOK"))
	secret := strings.TrimSpace(os.Getenv("DATADECK_DINGTALK_SECRET"))
	keyword := strings.TrimSpace(os.Getenv("DATADECK_DINGTALK_KEYWORD"))
	if hook == "" && secret == "" && keyword == "" {
		return nil, ""
	}
	// Rebuild requests from the fixed origin. Never accept userinfo, a port,
	// redirects, additional query parameters or an old pre-signed URL.
	token, ok := strings.CutPrefix(hook, dingTalkEndpoint+"?access_token=")
	if !ok || !dingToken.MatchString(token) {
		return nil, "钉钉 Webhook 无效，请使用官方机器人地址，仅保留 access_token 参数"
	}
	if keyword != "" && (!dingKeyword.MatchString(keyword) || strings.Contains(keyword, token) || secret != "" && strings.Contains(keyword, secret)) {
		return nil, "钉钉关键词需为 1 至 64 个文字、数字、空格、下划线或连字符，不能包含凭据"
	}
	return &dingTalkNotifier{
		token: token, secret: secret, keyword: keyword, now: time.Now,
		client: http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, ""
}

// Count all outbound attempts, including failed deliveries, against this
// process's budget. A locally denied attempt costs nothing. Return the
// delay until the oldest reservation expires, not a promise of a free slot.
func (n *dingTalkNotifier) reserve() (time.Time, time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	now := n.now()
	for len(n.recent) > 0 && now.Sub(n.recent[0]) >= time.Minute {
		n.recent = n.recent[1:]
	}
	if len(n.recent) >= 20 {
		return now, n.recent[0].Add(time.Minute).Sub(now)
	}
	n.recent = append(n.recent, now)
	return now, 0
}

func (n *dingTalkNotifier) endpoint(now time.Time) string {
	params := url.Values{"access_token": {n.token}}
	if n.secret != "" {
		ts := strconv.FormatInt(now.UnixMilli(), 10)
		mac := hmac.New(sha256.New, []byte(n.secret))
		mac.Write([]byte(ts + "\n" + n.secret))
		params.Set("timestamp", ts)
		params.Set("sign", base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	return dingTalkEndpoint + "?" + params.Encode()
}

func (n *dingTalkNotifier) Notify(ctx context.Context, a syncAlert) error {
	if !dingMessageID.MatchString(a.JobID) {
		return errors.New("任务 ID 无效，已跳过钉钉告警")
	}
	switch a.Category {
	case "同步失败", "临时故障重试耗尽", "提交状态未知", "回滚状态未知", "执行超时", "记录保存失败", "任务预检失败", "调度中断":
	default:
		return errors.New("未知故障分类，已跳过钉钉告警")
	}
	content := fmt.Sprintf("DataDeck 同步告警\n任务 ID %s\n故障类别 %s\n尝试次数 %d\n发生时间 %s", a.JobID, a.Category, a.Attempts, a.At.Format(time.RFC3339))
	return n.send(ctx, content)
}

func (n *dingTalkNotifier) send(ctx context.Context, content string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now, wait := n.reserve()
	if wait > 0 {
		return &dingFailure{message: "钉钉告警达到本机每分钟 20 条上限，未发送", local: true, wait: wait}
	}
	if n.keyword != "" {
		content = "【" + n.keyword + "】" + content
	}
	body, err := json.Marshal(map[string]any{"msgtype": "text", "text": map[string]string{"content": content}})
	if err != nil {
		return errors.New("钉钉告警编码失败")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.endpoint(now), bytes.NewReader(body))
	if err != nil {
		return errors.New("无法创建钉钉告警请求")
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	resp, err := n.client.Do(req)
	if err != nil {
		// A failed dial cannot have sent the request. A timeout after
		// writing may mean the receiver got it. Never retain a signed URL.
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			return &dingFailure{message: "钉钉告警请求失败，无法建立连接", temporary: true}
		}
		return &dingFailure{message: "钉钉告警请求失败或超时，投递结果未知", unknown: true}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		failure := &dingFailure{message: fmt.Sprintf("钉钉告警请求失败（HTTP %d）", resp.StatusCode)}
		switch resp.StatusCode {
		case http.StatusTooManyRequests, http.StatusServiceUnavailable:
			failure.temporary = true
			failure.wait = dingRetryAfter(resp.Header.Get("Retry-After"), n.now())
		default:
			failure.unknown = resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode < 300
		}
		return failure
	}
	var result struct {
		Code *int `json:"errcode"`
	}
	const maxReply = 4096
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxReply+1))
	if err != nil || len(raw) > maxReply || json.Unmarshal(raw, &result) != nil || result.Code == nil {
		return &dingFailure{message: "钉钉告警回执无效，投递结果未知", unknown: true}
	}
	if *result.Code != 0 {
		// The remote errmsg can contain IP addresses or request parameters.
		return fmt.Errorf("钉钉告警被拒绝（错误码 %d）", *result.Code)
	}
	return nil
}
