package controller

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) lines(marker string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var matched []string
	for _, line := range strings.Split(b.buf.String(), "\n") {
		if strings.Contains(line, marker) {
			matched = append(matched, line)
		}
	}
	return matched
}

// 客户端读到 marker 后才断开，保证网关已经处理并写出了对应事件。
type signalOnFlush struct {
	*httptest.ResponseRecorder
	marker string
	seen   chan struct{}
	once   *sync.Once
}

func (w signalOnFlush) Flush() {
	w.ResponseRecorder.Flush()
	if w.marker != "" && strings.Contains(w.Body.String(), w.marker) {
		w.once.Do(func() { close(w.seen) })
	}
}

// 上游发完开头事件后静默，直到网关关闭连接；pause 之后再发 late，用来区分保活与进展。
type silentUpstreamBody struct {
	head, late io.Reader
	pause      time.Duration
	silent     chan struct{}
	closed     chan struct{}
	silentOnce sync.Once
	closeOnce  sync.Once
}

func (b *silentUpstreamBody) Read(p []byte) (int, error) {
	if n, err := b.head.Read(p); err != io.EOF {
		return n, err
	}
	if b.pause > 0 {
		time.Sleep(b.pause)
		b.pause = 0
	}
	if n, err := b.late.Read(p); err != io.EOF {
		return n, err
	}
	// 扫描器再次来读，说明此前的事件都已交给处理协程。
	b.silentOnce.Do(func() { close(b.silent) })
	<-b.closed
	return 0, io.ErrClosedPipe
}

func (b *silentUpstreamBody) Close() error {
	b.closeOnce.Do(func() { close(b.closed) })
	return nil
}

func TestResponsesStreamDiagnosticForUnrecordedFailures(t *testing.T) {
	const created = `data: {"type":"response.created","response":{"id":"secret-response-id","instructions":"secret-instructions"}}` + "\n\n"
	const skeleton = `data: {"type":"response.output_item.added","item":{"id":"rs","type":"reasoning","summary":[]}}` + "\n\n"
	const text = `data: {"type":"response.output_text.delta","delta":"secret-answer"}` + "\n\n"
	const completed = `data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}}}` + "\n\n"
	const keepalive = `data: {"type":"keepalive"}` + "\n\n" + `data: {"type":"response.in_progress"}` + "\n\n"

	for _, tc := range []struct {
		name           string
		head, late     string
		pause          time.Duration
		awaitHeaders   bool // 上游还没回响应头时客户端就断开
		clientLeaves   bool
		leaveAfter     string // 为空时等上游进入静默即断开
		wantDiagnostic string
		minSilent      float64
		wantLogTypes   []int
	}{
		{name: "开头事件后静默时客户端断开", head: created + skeleton, clientLeaves: true, wantDiagnostic: "stage=after_headers reason=client_gone", wantLogTypes: []int{}},
		{name: "保活事件不算进展", head: created, late: keepalive, pause: 1100 * time.Millisecond, clientLeaves: true, leaveAfter: "response.in_progress", wantDiagnostic: "stage=after_headers reason=client_gone", minSilent: 1, wantLogTypes: []int{}},
		{name: "等响应头时客户端断开", awaitHeaders: true, clientLeaves: true, wantDiagnostic: "stage=awaiting_headers reason=client_gone", wantLogTypes: []int{}},
		{name: "已出正文后断开有消费记录", head: created + text, clientLeaves: true, leaveAfter: "secret-answer", wantLogTypes: []int{model.LogTypeConsume}},
		{name: "正常完成", head: created + text + completed, wantLogTypes: []int{model.LogTypeConsume}},
		{name: "客户端在场的上游失败有错误记录", head: `data: {"type":"response.failed","response":{"status":"failed","error":{"type":"invalid_request_error","message":"bad input"}}}` + "\n\n", wantLogTypes: []int{model.LogTypeError}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready := make(chan struct{})
			upstreamSilent := ready
			if tc.leaveAfter != "" {
				upstreamSilent = make(chan struct{})
			}
			_, name, _ := setupResponsesFailoverTest(t, relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				if tc.awaitHeaders {
					close(ready)
					<-req.Context().Done()
					return nil, req.Context().Err()
				}
				var body io.ReadCloser = io.NopCloser(strings.NewReader(tc.head))
				if tc.clientLeaves {
					body = &silentUpstreamBody{head: strings.NewReader(tc.head), late: strings.NewReader(tc.late), pause: tc.pause, silent: upstreamSilent, closed: make(chan struct{})}
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: body, Request: req}, nil
			}))
			router := gin.New()
			router.Use(middleware.RequestId(), func(c *gin.Context) {
				common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
				common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
				common.SetContextKey(c, constant.ContextKeyTokenId, 8701)
				common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
			}, middleware.Distribute())
			router.POST("/v1/responses", func(c *gin.Context) { Relay(c, types.RelayFormatOpenAIResponses) })
			require.NoError(t, model.DB.AutoMigrate(&model.User{}, &model.Token{}, &model.Log{}))
			common.LogConsumeEnabled, constant.ErrorLogEnabled = true, true

			logs := &syncLogBuffer{}
			common.LogWriterMu.Lock()
			previousWriter, previousErrorWriter := gin.DefaultWriter, gin.DefaultErrorWriter
			gin.DefaultWriter, gin.DefaultErrorWriter = logs, logs
			common.LogWriterMu.Unlock()
			t.Cleanup(func() {
				common.LogWriterMu.Lock()
				gin.DefaultWriter, gin.DefaultErrorWriter = previousWriter, previousErrorWriter
				common.LogWriterMu.Unlock()
			})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":%q,"input":"secret-prompt","store":false,"stream":true}`, name))).WithContext(ctx)
			for key, value := range map[string]string{"Content-Type": "application/json", "X-Twork-Client-Version": "4.0.0", "X-Twork-Client-Capabilities": "model-routes-v3", "X-Twork-Route-Mode": "model", "X-Twork-Agent-Runtime": "pi", "X-Twork-Wire-Api": "responses"} {
				req.Header.Set(key, value)
			}
			w := signalOnFlush{ResponseRecorder: httptest.NewRecorder(), marker: tc.leaveAfter, seen: ready, once: &sync.Once{}}
			done := make(chan struct{})
			go func() {
				defer close(done)
				router.ServeHTTP(w, req)
			}()
			if tc.clientLeaves {
				select {
				case <-ready:
					cancel()
				case <-time.After(5 * time.Second):
					t.Error("没有走到断开时机")
					cancel()
				}
			}
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				require.FailNow(t, "网关没有结束请求")
			}

			var logTypes []int
			require.NoError(t, model.LOG_DB.Model(&model.Log{}).Order("id").Pluck("type", &logTypes).Error)
			assert.ElementsMatch(t, tc.wantLogTypes, logTypes)

			lines := logs.lines("responses_stream_diagnostic")
			if tc.wantDiagnostic == "" {
				assert.Empty(t, lines)
				return
			}
			require.Len(t, lines, 1)
			line := lines[0]
			requestID := w.Header().Get(common.RequestIdKey)
			require.NotEmpty(t, requestID)
			assert.Contains(t, line, "| "+requestID+" |")
			assert.Contains(t, line, fmt.Sprintf("channel_id=9700 model=%q %s elapsed_s=", name, tc.wantDiagnostic))
			wantEvents := strings.Count(tc.head+tc.late, "data: ")
			assert.Contains(t, line, fmt.Sprintf("upstream_events=%d ", wantEvents))
			assert.NotContains(t, line, "secret-")
			match := regexp.MustCompile(`silent_s=([0-9.]+)`).FindStringSubmatch(line)
			require.Len(t, match, 2, line)
			silent, err := strconv.ParseFloat(match[1], 64)
			require.NoError(t, err)
			assert.GreaterOrEqual(t, silent, tc.minSilent)
		})
	}
}
