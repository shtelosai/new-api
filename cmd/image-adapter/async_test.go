package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func asyncPicture(t *testing.T, width, height int) []byte {
	t.Helper()
	var b bytes.Buffer
	require.NoError(t, png.Encode(&b, image.NewRGBA(image.Rect(0, 0, width, height))))
	return b.Bytes()
}

func TestKieTaskMapsFamiliesAndEditInputs(t *testing.T) {
	picture := asyncPicture(t, 1024, 1024)
	var submits, uploads atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer supplier-key", r.Header.Get("Authorization"))
		switch r.URL.Path {
		case "/api/file-stream-upload":
			uploads.Add(1)
			require.NoError(t, r.ParseMultipartForm(1<<20))
			defer r.MultipartForm.RemoveAll()
			f, _, err := r.FormFile("file")
			require.NoError(t, err)
			defer f.Close()
			b, err := io.ReadAll(f)
			require.NoError(t, err)
			assert.Equal(t, picture, b)
			assert.NotEmpty(t, r.FormValue("fileName"))
			io.WriteString(w, `{"success":true,"code":200,"data":{"downloadUrl":"https://files.example/input.png"}}`)
		case "/api/v1/jobs/createTask":
			submits.Add(1)
			b, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			model := gjson.GetBytes(b, "model").String()
			assert.Contains(t, []string{"gpt-image-2-5-flare-text-to-image", "gpt-image-2-5-flare-image-to-image", "gpt-image-2-5-sunburst-text-to-image", "gpt-image-2-5-sunburst-image-to-image"}, model)
			if strings.Contains(model, "image-to-image") {
				assert.Equal(t, "https://files.example/input.png", gjson.GetBytes(b, "input.input_urls.0").String())
			}
			expected := "1K"
			if strings.Contains(model, "sunburst") {
				expected = "4K"
			}
			assert.Equal(t, expected, gjson.GetBytes(b, "input.resolution").String())
			assert.Equal(t, "1:1", gjson.GetBytes(b, "input.aspect_ratio").String())
			assert.Equal(t, "transparent", gjson.GetBytes(b, "input.background").String())
			assert.False(t, gjson.GetBytes(b, "input.quality").Exists())
			assert.False(t, gjson.GetBytes(b, "input.output_format").Exists())
			assert.False(t, gjson.GetBytes(b, "input.output_compression").Exists())
			assert.False(t, gjson.GetBytes(b, "input.mask_url").Exists())
			io.WriteString(w, `{"code":200,"data":{"taskId":"kie_abc"}}`)
		case "/api/v1/jobs/recordInfo":
			assert.Equal(t, "kie_abc", r.URL.Query().Get("taskId"))
			io.WriteString(w, `{"code":200,"data":{"taskId":"kie_abc","state":"success","resultJson":"{\"resultUrls\":[\"https://files.example/output.png\"]}"}}`)
		default:
			t.Errorf("意外请求 %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
	provider := &Kie{BaseURL: upstream.URL, UploadBaseURL: upstream.URL, Key: "supplier-key", Client: upstream.Client()}
	for _, family := range []string{"flare", "sunburst"} {
		for _, edit := range []bool{false, true} {
			resolution := "1k"
			if family == "sunburst" {
				resolution = "4k"
			}
			req := &AsyncRequest{JobID: "job", Model: "gpt-image-2.5-" + family, Prompt: "杯子", Size: "1:1", Resolution: resolution, Background: "transparent", OutputFormat: "png"}
			if edit {
				req.ImageURLs = []string{"data:image/png;base64," + base64.StdEncoding.EncodeToString(picture)}
			}
			require.Nil(t, provider.ValidateTask(req))
			id, err := provider.SubmitTask(context.Background(), req)
			require.Nil(t, err)
			assert.Equal(t, "kie_abc", id)
			result, err := provider.PollTask(context.Background(), id)
			require.Nil(t, err)
			assert.Equal(t, []string{"https://files.example/output.png"}, result.URLs)
		}
	}
	assert.Equal(t, int32(4), submits.Load())
	assert.Equal(t, int32(2), uploads.Load())
}

func TestAsyncHTTPPersistsIdempotencyAndSurvivesRestart(t *testing.T) {
	var submits, polls atomic.Int32
	picture := asyncPicture(t, 2880, 2880)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/images/generations":
			submits.Add(1)
			b, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			assert.Equal(t, "1:1", gjson.GetBytes(b, "size").String())
			assert.Equal(t, "4k", gjson.GetBytes(b, "resolution").String())
			assert.Equal(t, int64(1), gjson.GetBytes(b, "n").Int())
			io.WriteString(w, `{"data":[{"task_id":"task_one"}]}`)
		case "/v1/tasks/task_one":
			polls.Add(1)
			io.WriteString(w, `{"data":{"status":"completed","result":{"images":[{"url":"https://files.example/result.png"}]}}}`)
		default:
			t.Errorf("意外请求 %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
	provider := &APIMart{BaseURL: upstream.URL + "/v1", Key: "supplier-key", Client: upstream.Client()}
	routes := map[string]Route{"apimart": {Provider: provider, AsyncProvider: provider, Token: "route-key", Models: map[string]bool{"gpt-image-2.5-sunburst": true}}, "other": {AsyncProvider: provider, Token: "other-key", Models: map[string]bool{"gpt-image-2.5-sunburst": true}}}
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(picture))}, nil
	})}
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 2, MaxPending: 20, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	manager, err := openAsyncManager(config, routes, client, time.Millisecond)
	require.NoError(t, err)
	server := &Server{Routes: routes, Slots: make(chan struct{}, 1), Async: manager}
	call := func(method, path, body, key string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+key)
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		return w
	}
	payload := `{"job_id":"job-stable","model":"gpt-image-2.5-sunburst","prompt":"杯子","size":"1:1","resolution":"4k"}`
	for i := 0; i < 2; i++ {
		w := call("POST", "/apimart/v1/image-tasks", payload, "route-key")
		require.Equal(t, 202, w.Code, w.Body.String())
	}
	assert.Equal(t, 409, call("POST", "/apimart/v1/image-tasks", strings.ReplaceAll(payload, "杯子", "猫"), "route-key").Code)
	assert.Equal(t, 401, call("GET", "/other/v1/image-tasks/job-stable", "", "route-key").Code)
	assert.Equal(t, 404, call("GET", "/other/v1/image-tasks/job-stable", "", "other-key").Code)
	// 提交后模拟进程重启；恢复只查询已保存的上游任务 ID。
	require.NoError(t, manager.runOnce(context.Background()))
	assert.Equal(t, int32(1), submits.Load())
	require.NoError(t, manager.Close())
	manager, err = openAsyncManager(config, routes, client, time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	server.Async = manager
	require.NoError(t, manager.runOnce(context.Background()))
	require.NoError(t, manager.runOnce(context.Background()))
	w := call("GET", "/apimart/v1/image-tasks/job-stable", "", "route-key")
	require.Equal(t, 200, w.Code, w.Body.String())
	assert.Equal(t, "succeeded", gjson.GetBytes(w.Body.Bytes(), "status").String())
	assert.Equal(t, "2880x2880", gjson.GetBytes(w.Body.Bytes(), "actual_size").String())
	result := call("GET", "/apimart/v1/image-tasks/job-stable/result", "", "route-key")
	require.Equal(t, 200, result.Code)
	assert.Equal(t, picture, result.Body.Bytes())
	assert.Equal(t, "image/png", result.Header().Get("Content-Type"))
	assert.Equal(t, int32(1), submits.Load())
	assert.Equal(t, int32(1), polls.Load())
	// 相同 ID 在完成后仍返回同一任务，不再次计费。
	assert.Equal(t, 202, call("POST", "/apimart/v1/image-tasks", payload, "route-key").Code)
}

func TestAsyncUnknownSubmissionIsNeverRetried(t *testing.T) {
	var submits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { submits.Add(1); w.WriteHeader(500) }))
	defer upstream.Close()
	provider := &Kie{BaseURL: upstream.URL, Client: upstream.Client()}
	routes := map[string]Route{"kie": {AsyncProvider: provider, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 5, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	manager, err := openAsyncManager(config, routes, resultClient(), time.Millisecond)
	require.NoError(t, err)
	req := &AsyncRequest{JobID: "uncertain", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"}
	_, apiErr := manager.create("kie", req)
	require.Nil(t, apiErr)
	require.NoError(t, manager.runOnce(context.Background()))
	require.NoError(t, manager.Close())
	manager, err = openAsyncManager(config, routes, resultClient(), time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	require.NoError(t, manager.runOnce(context.Background()))
	task, err := manager.get("kie", "uncertain")
	require.NoError(t, err)
	assert.Equal(t, "unknown", task.Status)
	assert.False(t, task.Retryable)
	assert.Equal(t, int32(1), submits.Load())
	// 外部提交前落盘 submitting，崩溃没有 ID 时保守停止。
	raw, err := common.Marshal(req)
	require.NoError(t, err)
	require.NoError(t, manager.db.Create(&asyncTask{Key: asyncTaskKey("kie", "crash"), JobID: "crash", Route: "kie", Payload: raw, Status: "submitting", DeadlineAt: time.Now().Add(time.Hour).Unix()}).Error)
	require.NoError(t, manager.runOnce(context.Background()))
	task, err = manager.get("kie", "crash")
	require.NoError(t, err)
	assert.Equal(t, "unknown", task.Status)
	assert.False(t, task.Retryable)
}

func TestAsyncRejectsUnsupportedAndInvalidBeforeSubmission(t *testing.T) {
	provider := &Kie{}
	base := AsyncRequest{JobID: "job", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"}
	for _, tt := range []struct {
		name      string
		change    func(*AsyncRequest)
		code      string
		retryable bool
	}{
		{"quality", func(r *AsyncRequest) { r.Quality = "high" }, "unsupported_image_options", true},
		{"format", func(r *AsyncRequest) { r.OutputFormat = "webp" }, "unsupported_image_options", true},
		{"ratio", func(r *AsyncRequest) { r.Size = "5:4" }, "unsupported_image_options", true},
		{"private", func(r *AsyncRequest) { r.ImageURLs = []string{"https://127.0.0.1/secret"} }, "invalid_request_error", false},
		{"credential", func(r *AsyncRequest) { r.ImageURLs = []string{"https://token@example.com/secret"} }, "invalid_request_error", false},
		{"broken", func(r *AsyncRequest) { r.ImageURLs = []string{"data:image/png;base64,YmFk"} }, "invalid_image_input", false},
		{"path", func(r *AsyncRequest) { r.JobID = "../escape" }, "invalid_request_error", false},
		{"unknown family", func(r *AsyncRequest) { r.Model = "gpt-image-unknown" }, "invalid_request_error", false},
		{"compression", func(r *AsyncRequest) { n := 101; r.OutputCompression = &n; r.OutputFormat = "jpeg" }, "invalid_request_error", false},
		{"mask", func(r *AsyncRequest) { r.MaskURL = "https://example.com/mask.png" }, "invalid_request_error", false},
		{"mask with reference", func(r *AsyncRequest) {
			r.ImageURLs = []string{"https://example.com/ref.png"}
			r.MaskURL = "https://example.com/mask.png"
		}, "unsupported_image_options", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := base
			tt.change(&req)
			e := provider.ValidateTask(&req)
			require.NotNil(t, e)
			assert.Equal(t, tt.code, e.Code)
			assert.Equal(t, tt.retryable, e.Retryable)
		})
	}
}

// runOnce 同步推进一轮，不能与 Start 混用：先各取一批再一起推进，同一任务一轮只走一步。
func (m *AsyncManager) runOnce(ctx context.Context) error {
	transfers, err := m.nextTransfers()
	if err != nil {
		return err
	}
	polls, err := m.nextPolls()
	if err != nil {
		return err
	}
	return m.advanceAll(ctx, append(transfers, polls...))
}

// get 不读 payload，断言库内参考图须单独查这一列。
func storedPayload(t *testing.T, manager *AsyncManager, key string) []byte {
	t.Helper()
	var task asyncTask
	require.NoError(t, manager.db.Select("payload").First(&task, "key = ?", key).Error)
	return task.Payload
}

func TestAsyncDownloadRecoveryAndExpiryNeverRegenerates(t *testing.T) {
	var submits, downloads atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/jobs/createTask" {
			submits.Add(1)
			io.WriteString(w, `{"code":200,"data":{"taskId":"task_result"}}`)
			return
		}
		io.WriteString(w, `{"code":200,"data":{"taskId":"task_result","state":"success","resultJson":"{\"resultUrls\":[\"https://cdn.example/result.png\"]}"}}`)
	}))
	defer upstream.Close()
	provider := &Kie{BaseURL: upstream.URL, Client: upstream.Client()}
	routes := map[string]Route{"kie": {AsyncProvider: provider, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	picture := asyncPicture(t, 1254, 1254)
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		assert.Empty(t, r.Header.Get("Authorization"))
		if downloads.Add(1) == 1 {
			return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("busy"))}, nil
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(picture))}, nil
	})}
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 2, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	manager, err := openAsyncManager(config, routes, client, time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	request := &AsyncRequest{JobID: "recover", Model: "gpt-image-2.5-flare", Prompt: "杯子", Size: "1:1", Resolution: "1k"}
	_, e := manager.create("kie", request)
	require.Nil(t, e)
	for i := 0; i < 3; i++ {
		require.NoError(t, manager.runOnce(context.Background()))
	}
	task, err := manager.get("kie", "recover")
	require.NoError(t, err)
	assert.Equal(t, "running", task.Status)
	assert.False(t, task.Retryable)
	for i := 0; i < 2; i++ {
		require.NoError(t, manager.runOnce(context.Background()))
	}
	task, err = manager.get("kie", "recover")
	require.NoError(t, err)
	assert.Equal(t, "succeeded", task.Status)
	assert.Equal(t, "1254x1254", task.ActualSize)
	assert.Equal(t, int32(1), submits.Load())
	// 结束后立即丢弃提示词与参考图，靠请求哈希保持幂等。
	assert.Empty(t, storedPayload(t, manager, task.Key))
	replay, e := manager.create("kie", request)
	require.Nil(t, e)
	assert.Equal(t, "succeeded", replay.Status)
	require.NoError(t, manager.db.Model(task).Update("updated_at", time.Now().Add(-25*time.Hour).Unix()).Error)
	require.NoError(t, manager.cleanup())
	task, err = manager.get("kie", "recover")
	require.NoError(t, err)
	assert.True(t, task.Expired)
	assert.Empty(t, storedPayload(t, manager, task.Key))
	_, e = manager.create("kie", request)
	require.Nil(t, e)
	server := &Server{Routes: routes, Async: manager}
	r := httptest.NewRequest("GET", "/kie/v1/image-tasks/recover/result", nil)
	r.Header.Set("Authorization", "Bearer key")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	assert.Equal(t, 410, w.Code)
	require.NoError(t, manager.runOnce(context.Background()))
	assert.Equal(t, int32(1), submits.Load())
}

func TestAsyncStoreLockCapacityAndClientCancellation(t *testing.T) {
	var submits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t, r.Context().Err())
		submits.Add(1)
		io.WriteString(w, `{"code":200,"data":{"taskId":"accepted"}}`)
	}))
	defer upstream.Close()
	provider := &Kie{BaseURL: upstream.URL, Client: upstream.Client()}
	routes := map[string]Route{"kie": {AsyncProvider: provider, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	manager, err := openAsyncManager(config, routes, resultClient(), time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	_, err = openAsyncManager(config, routes, resultClient(), time.Millisecond)
	require.Error(t, err)
	server := &Server{Routes: routes, Async: manager, Slots: make(chan struct{}, 1)}
	server.Slots <- struct{}{}
	// 客户端断开也不取消已经持久受理的任务，且旧同步 slots 满不影响新队列。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest("POST", "/kie/v1/image-tasks", strings.NewReader(`{"job_id":"one","model":"gpt-image-2.5-flare","prompt":"猫","resolution":"1k","size":"1:1"}`)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer key")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	require.Equal(t, 202, w.Code, w.Body.String())
	_, e := manager.create("kie", &AsyncRequest{JobID: "two", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
	require.NotNil(t, e)
	assert.Equal(t, 429, e.Status)
	assert.True(t, e.Retryable)
	require.NoError(t, manager.runOnce(context.Background()))
	assert.Equal(t, int32(1), submits.Load())
}

func TestKieSubmitRejectionsSeparateKnownFromUnknown(t *testing.T) {
	for _, tt := range []struct {
		status             int
		body               string
		retryable, unknown bool
	}{
		{429, `{}`, true, false}, {200, `{"code":429}`, true, false},
		{402, `{}`, true, false}, {403, `{}`, true, false}, {404, `{}`, true, false},
		{200, `{"code":401}`, true, false}, {200, `{"code":402}`, true, false}, {200, `{"code":403}`, true, false}, {200, `{"code":404}`, true, false},
		{400, `{}`, false, false}, {422, `{}`, false, false}, {200, `{"code":400}`, false, false}, {200, `{"code":422}`, false, false},
		{408, `{}`, false, true}, {402, `{"data":{"taskId":"invalid/id"}}`, false, true}, {500, `{}`, false, true}, {200, `{"code":500}`, false, true}, {200, `{"code":200,"data":{}}`, false, true}, {401, `{}`, true, false},
	} {
		t.Run(strconv.Itoa(tt.status)+tt.body, func(t *testing.T) {
			var submits atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				submits.Add(1)
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			}))
			defer upstream.Close()
			p := &Kie{BaseURL: upstream.URL, Client: upstream.Client()}
			_, e := p.SubmitTask(context.Background(), &AsyncRequest{JobID: "job", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
			require.NotNil(t, e)
			assert.Equal(t, tt.retryable, e.Retryable)
			assert.Equal(t, tt.unknown, e.Unknown)
			assert.Equal(t, int32(1), submits.Load())
		})
	}
}

func TestKieCallbackVerifiesSignatureAndOnlyQueriesProvider(t *testing.T) {
	var polls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.Add(1)
		io.WriteString(w, `{"code":200,"data":{"taskId":"upstream","state":"generating"}}`)
	}))
	defer upstream.Close()
	p := &Kie{BaseURL: upstream.URL, Client: upstream.Client(), CallbackURL: "https://callback.example/kie", WebhookKey: "webhook-key"}
	routes := map[string]Route{"kie": {AsyncProvider: p, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, resultClient(), time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	task, e := manager.create("kie", &AsyncRequest{JobID: "callback-job", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
	require.Nil(t, e)
	task.Status = "running"
	task.ProviderTaskID = "upstream"
	require.NoError(t, manager.save(task))
	server := &Server{Routes: routes, Async: manager}
	for _, scenario := range []string{"missing", "expired", "valid", "replay"} {
		r := httptest.NewRequest("POST", "/kie/v1/image-tasks/callback", strings.NewReader(`{"data":{"taskId":"upstream","state":"success","resultJson":"forged"}}`))
		timestamp := time.Now().Unix()
		if scenario == "expired" {
			timestamp -= 301
		}
		stamp := strconv.FormatInt(timestamp, 10)
		mac := hmac.New(sha256.New, []byte("webhook-key"))
		mac.Write([]byte("upstream." + stamp))
		r.Header.Set("X-Webhook-Timestamp", stamp)
		if scenario != "missing" {
			r.Header.Set("X-Webhook-Signature", base64.StdEncoding.EncodeToString(mac.Sum(nil)))
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		if scenario == "missing" || scenario == "expired" {
			assert.Equal(t, 401, w.Code)
		} else {
			assert.Equal(t, 200, w.Code)
		}
	}
	task, err = manager.get("kie", "callback-job")
	require.NoError(t, err)
	assert.Equal(t, "running", task.Status)
	assert.Empty(t, task.ResultURLs)
	require.NoError(t, manager.runOnce(context.Background()))
	assert.Equal(t, int32(1), polls.Load())
}

func TestAsyncHTTPRejectsUnknownAndBatchParameters(t *testing.T) {
	p := &Kie{}
	routes := map[string]Route{"kie": {AsyncProvider: p, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, resultClient(), time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	server := &Server{Routes: routes, Async: manager}
	for _, extra := range []string{`,"n":2`, `,"callBackUrl":"https://example.com"`, `,"bad":"value"`} {
		r := httptest.NewRequest("POST", "/kie/v1/image-tasks", strings.NewReader(`{"job_id":"job","model":"gpt-image-2.5-flare","prompt":"猫","size":"1:1","resolution":"1k"`+extra+`}`))
		r.Header.Set("Authorization", "Bearer key")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		assert.Equal(t, 400, w.Code)
	}
	var count int64
	require.NoError(t, manager.db.Model(&asyncTask{}).Count(&count).Error)
	assert.Zero(t, count)
	server.Async = nil
	r := httptest.NewRequest("POST", "/kie/v1/image-tasks", strings.NewReader(`{}`))
	r.Header.Set("Authorization", "Bearer key")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	assert.Equal(t, 404, w.Code)
}

func TestAsyncConcurrentCreateCommitsOneTask(t *testing.T) {
	p := &Kie{}
	routes := map[string]Route{"kie": {AsyncProvider: p, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, resultClient(), time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	ready := make(chan struct{})
	out := make(chan *AsyncError, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-ready
			_, e := manager.create("kie", &AsyncRequest{JobID: "same", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
			out <- e
		}()
	}
	close(ready)
	require.Nil(t, <-out)
	require.Nil(t, <-out)
	var count int64
	require.NoError(t, manager.db.Model(&asyncTask{}).Count(&count).Error)
	assert.Equal(t, int64(1), count)
}

func TestAsyncWorkerRunsIndependentlyOfHTTPAndStopsCleanly(t *testing.T) {
	submitted := make(chan struct{}, 1)
	finished := make(chan struct{}, 1)
	picture := asyncPicture(t, 1254, 1254)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/jobs/createTask" {
			submitted <- struct{}{}
			io.WriteString(w, `{"code":200,"data":{"taskId":"background"}}`)
			return
		}
		io.WriteString(w, `{"code":200,"data":{"taskId":"background","state":"success","resultJson":"{\"resultUrls\":[\"https://cdn.example/output.png\"]}"}}`)
	}))
	defer upstream.Close()
	p := &Kie{BaseURL: upstream.URL, Client: upstream.Client()}
	routes := map[string]Route{"kie": {AsyncProvider: p, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		finished <- struct{}{}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(picture))}, nil
	})}
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, client, time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	manager.Start()
	server := httptest.NewServer(&Server{Routes: routes, Async: manager})
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", server.URL+"/kie/v1/image-tasks", strings.NewReader(`{"job_id":"background-job","model":"gpt-image-2.5-flare","prompt":"猫","size":"1:1","resolution":"1k"}`))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer key")
	response, err := server.Client().Do(req)
	require.NoError(t, err)
	require.Equal(t, 202, response.StatusCode)
	response.Body.Close()
	cancel()
	select {
	case <-submitted:
	case <-time.After(30 * time.Second):
		t.Fatal("任务未提交")
	}
	select {
	case <-finished:
	case <-time.After(30 * time.Second):
		t.Fatal("客户端断开后任务未继续")
	}
	require.NoError(t, manager.Close())
	// Close 等待当前工作落盘；再次打开后仍有最终图片。
	manager2, err := openAsyncManager(manager.config, routes, client, time.Millisecond)
	require.NoError(t, err)
	defer manager2.Close()
	task, err := manager2.get("kie", "background-job")
	require.NoError(t, err)
	assert.Equal(t, "succeeded", task.Status)
}

func TestAsyncAcceptedInvalidResultsNeverPermitFallback(t *testing.T) {
	for _, scenario := range []string{"corrupt", "wrong_format", "wrong_native_resolution", "opaque"} {
		t.Run(scenario, func(t *testing.T) {
			picture := asyncPicture(t, 1024, 1024)
			if scenario == "corrupt" {
				picture = []byte("bad")
			}
			if scenario == "opaque" {
				var buf bytes.Buffer
				img := image.NewRGBA(image.Rect(0, 0, 1024, 1024))
				for i := 3; i < len(img.Pix); i += 4 {
					img.Pix[i] = 255
				}
				require.NoError(t, png.Encode(&buf, img))
				picture = buf.Bytes()
			}
			provider := &APIMart{}
			routes := map[string]Route{"apimart": {AsyncProvider: provider, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true, "gpt-image-2.5-sunburst": true}}}
			client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(picture))}, nil
			})}
			manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, client, time.Millisecond)
			require.NoError(t, err)
			defer manager.Close()
			request := &AsyncRequest{JobID: "bad-result", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"}
			expected := "image_result_invalid"
			if scenario == "wrong_format" {
				request.OutputFormat = "jpeg"
				expected = "image_output_format_mismatch"
			}
			if scenario == "wrong_native_resolution" {
				request.Model = "gpt-image-2.5-sunburst"
				request.Resolution = "4k"
				expected = "image_resolution_mismatch"
			}
			if scenario == "opaque" {
				request.Background = "transparent"
				expected = "image_transparency_mismatch"
			}
			task, e := manager.create("apimart", request)
			require.Nil(t, e)
			task.Status = "downloading"
			task.ProviderTaskID = "task_accepted"
			task.ResultURLs = []byte(`["https://cdn.example/output.png"]`)
			require.NoError(t, manager.save(task))
			require.NoError(t, manager.runOnce(context.Background()))
			task, err = manager.get("apimart", "bad-result")
			require.NoError(t, err)
			assert.Equal(t, "failed", task.Status)
			assert.Equal(t, expected, task.ErrorCode)
			assert.False(t, task.Retryable)
		})
	}
}

func TestAsyncStorageRejectsSharedReadableDirectory(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "shared")
	require.NoError(t, os.Mkdir(directory, 0755))
	require.NoError(t, os.Chmod(directory, 0755))
	_, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: directory, Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, nil, resultClient(), time.Second)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "0700")
	_, err = os.Stat(filepath.Join(directory, "tasks.sqlite"))
	assert.True(t, os.IsNotExist(err))
}

func TestConfiguredAsyncIsOptInAndMissingWebhookKeyUsesPolling(t *testing.T) {
	t.Setenv("ASYNC_TEST_KIE_KEY", "supplier-key")
	t.Setenv("ASYNC_TEST_INTERNAL_KEY", strings.Repeat("k", 32))
	t.Setenv("ASYNC_TEST_WEBHOOK_KEY", "")
	config := Config{Listen: "127.0.0.1:8320", TimeoutSeconds: 270, PollIntervalMS: 100, MaxInFlight: 1, Async: AsyncConfig{DataDir: filepath.Join(t.TempDir(), "private"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, Providers: map[string]ProviderConfig{"kie": {Adapter: "kie", BaseURL: "https://api.kie.ai", APIKeyEnv: "ASYNC_TEST_KIE_KEY", AuthTokenEnv: "ASYNC_TEST_INTERNAL_KEY", Models: []string{"gpt-image-2.5-flare"}, AsyncEnabled: true, CallbackURL: "https://callback.example/kie", WebhookKeyEnv: "ASYNC_TEST_WEBHOOK_KEY"}}}
	server, err := configuredServer(config)
	require.NoError(t, err)
	assert.Nil(t, server.Async)
	_, err = os.Stat(config.Async.DataDir)
	assert.True(t, os.IsNotExist(err))
	config.Async.Enabled = true
	server, err = configuredServer(config)
	require.NoError(t, err)
	require.NotNil(t, server.Async)
	defer server.Async.Close()
	provider, ok := server.Routes["kie"].AsyncProvider.(*Kie)
	require.True(t, ok)
	assert.Empty(t, provider.WebhookKey)
	assert.Equal(t, "https://api.kie.ai", provider.UploadBaseURL)
	r := httptest.NewRequest("POST", "/kie/v1/images/generations", strings.NewReader(`{}`))
	r.Header.Set("Authorization", "Bearer "+strings.Repeat("k", 32))
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	assert.Equal(t, 404, w.Code)
	r = httptest.NewRequest("POST", "/kie/v1/image-tasks/callback", strings.NewReader(`{}`))
	w = httptest.NewRecorder()
	server.ServeHTTP(w, r)
	assert.Equal(t, 404, w.Code)
}

func TestAsyncAllowsFortyMegapixelsButRejectsUnsafeDimensions(t *testing.T) {
	for _, tt := range []struct {
		width, height int
		allowed       bool
	}{
		{8000, 5000, true}, {8000, 5001, false}, {8193, 1000, false}, {0, 1024, false}, {1024, -1, false},
	} {
		assert.Equal(t, tt.allowed, validImageDimensions(image.Config{Width: tt.width, Height: tt.height}), "%dx%d", tt.width, tt.height)
	}
}

func TestAsyncResultAllows64MiBAndDoesNotDeliverLargerFiles(t *testing.T) {
	picture := make([]byte, 64<<20)
	copy(picture, asyncPicture(t, 1024, 1024))
	provider := &Kie{}
	routes := map[string]Route{"kie": {AsyncProvider: provider, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(picture))}, nil
	})}
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, client, time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	task, e := manager.create("kie", &AsyncRequest{JobID: "large-output", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
	require.Nil(t, e)
	task.Status = "downloading"
	task.ProviderTaskID = "upstream"
	task.ResultURLs = []byte(`["https://cdn.example/output.png"]`)
	require.NoError(t, manager.save(task))
	require.NoError(t, manager.runOnce(context.Background()))
	task, err = manager.get("kie", "large-output")
	require.NoError(t, err)
	require.Equal(t, "succeeded", task.Status)
	server := &Server{Routes: routes, Async: manager}
	r := httptest.NewRequest("GET", "/kie/v1/image-tasks/large-output/result", nil)
	r.Header.Set("Authorization", "Bearer key")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	require.Equal(t, 200, w.Code)
	assert.Len(t, w.Body.Bytes(), 64<<20)
	// 结果文件被异常扩长时拒绝交付；不能把超限文件当成功图片。
	f, err := os.OpenFile(filepath.Join(manager.config.DataDir, "results", task.Key), os.O_APPEND|os.O_WRONLY, 0600)
	require.NoError(t, err)
	_, err = f.Write([]byte{0})
	require.NoError(t, err)
	require.NoError(t, f.Close())
	w = httptest.NewRecorder()
	server.ServeHTTP(w, r)
	assert.Equal(t, 503, w.Code)
}

func TestKieNativeSizesAcceptVerifiedSamplesWithoutClosedAllowlist(t *testing.T) {
	for _, tt := range []struct {
		resolution    string
		width, height int
		accepted      bool
	}{
		{"1k", 1024, 1024, true}, {"1k", 1254, 1254, true}, {"1k", 1280, 1280, true}, {"2k", 2048, 2048, true}, {"4k", 2880, 2880, true},
		{"4k", 2048, 2048, false}, {"2k", 1024, 1024, false}, {"1k", 1024, 768, false},
	} {
		assert.Equal(t, tt.accepted, kieNativeSizeMatches("1:1", tt.resolution, tt.width, tt.height))
	}
	assert.True(t, kieNativeSizeMatches("16:9", "4k", 3840, 2160))
	assert.False(t, kieNativeSizeMatches("16:9", "4k", 3840, 2048))
	assert.False(t, kieNativeSizeMatches("3:1", "4k", 3000, 1000))
	assert.True(t, kieNativeSizeMatches("1:1", "2k", 2048, 2040))
	assert.False(t, kieNativeSizeMatches("1:1", "2k", 2048, 2000))
	// Nano Banana 3 实测尺寸。
	assert.True(t, kieNativeSizeMatches("16:9", "1k", 1344, 756))
	assert.True(t, kieNativeSizeMatches("16:9", "2k", 2720, 1530))
	assert.True(t, kieNativeSizeMatches("1:1", "4k", 4096, 4096))
}

func TestAsyncInputsEnforceDecodedAndAggregateEncodedLimits(t *testing.T) {
	picture := make([]byte, 15<<20)
	copy(picture, asyncPicture(t, 16, 16))
	value := "data:image/png;base64," + base64.StdEncoding.EncodeToString(picture)
	// 三张15MiB图片的编码正文连同Data URL前缀超过60MiB，在提交前拒绝。
	request := &AsyncRequest{JobID: "large-input", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k", ImageURLs: []string{value, value, value}}
	e := validateAsyncRequest(request)
	require.NotNil(t, e)
	assert.Equal(t, "invalid_request_error", e.Code)
	assert.Contains(t, e.Message, "总大小")
	// URL输入下载后遵守相同编码总量；两张20MiB与一张4MiB仍在60MiB内。
	twenty := make([]byte, 20<<20)
	copy(twenty, picture[:1024])
	four := make([]byte, 4<<20)
	copy(four, picture[:1024])
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		body := twenty
		if strings.HasSuffix(r.URL.Path, "small.png") {
			body = four
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})}
	request.ImageURLs = []string{"https://cdn.example/a.png", "https://cdn.example/b.png", "https://cdn.example/small.png"}
	require.Nil(t, prepareAsyncInputs(context.Background(), client, request))
	// 蒙版独立4MiB上限必须在受理前生效。
	request.ImageURLs = []string{"https://cdn.example/a.png"}
	request.MaskURL = value
	e = validateAsyncRequest(request)
	require.NotNil(t, e)
	assert.Equal(t, "invalid_image_input", e.Code)
	// 单张参考图恰20MiB可读取，超1字节则拒绝。
	_, _, e = decodeImageInput("data:image/png;base64,"+base64.StdEncoding.EncodeToString(twenty), 20<<20)
	require.Nil(t, e)
	tooLarge := append(twenty, byte(0))
	_, _, e = decodeImageInput("data:image/png;base64,"+base64.StdEncoding.EncodeToString(tooLarge), 20<<20)
	require.NotNil(t, e)
}

func TestAsyncRejectedResponseWithTaskIDKeepsPollingInsteadOfFallback(t *testing.T) {
	for _, tt := range []struct {
		status     int
		body       string
		wantStatus string
		retryable  bool
	}{
		{402, `{"code":402}`, "failed", true},
		{200, `{"code":402}`, "failed", true},
		{402, `{"code":402,"data":{"taskId":"accepted-despite-error"}}`, "running", false},
		{200, `{"code":402,"data":{"taskId":"accepted-despite-error"}}`, "running", false},
		{500, `{"code":500,"data":{"taskId":"accepted-despite-error"}}`, "running", false},
	} {
		t.Run(strconv.Itoa(tt.status)+tt.body, func(t *testing.T) {
			var submits, polls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v1/jobs/createTask" {
					submits.Add(1)
					w.WriteHeader(tt.status)
					io.WriteString(w, tt.body)
					return
				}
				polls.Add(1)
				assert.Equal(t, "accepted-despite-error", r.URL.Query().Get("taskId"))
				io.WriteString(w, `{"code":200,"data":{"taskId":"accepted-despite-error","state":"generating"}}`)
			}))
			defer upstream.Close()
			p := &Kie{BaseURL: upstream.URL, Client: upstream.Client()}
			routes := map[string]Route{"kie": {AsyncProvider: p, Token: "key", Models: map[string]bool{"gpt-image-2.5-sunburst": true}}}
			manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, resultClient(), time.Millisecond)
			require.NoError(t, err)
			defer manager.Close()
			request := &AsyncRequest{JobID: "funds", Model: "gpt-image-2.5-sunburst", Prompt: "猫", Size: "1:1", Resolution: "4k"}
			_, e := manager.create("kie", request)
			require.Nil(t, e)
			require.NoError(t, manager.runOnce(context.Background()))
			task, err := manager.get("kie", "funds")
			require.NoError(t, err)
			assert.Equal(t, tt.wantStatus, task.Status)
			assert.Equal(t, tt.retryable, task.Retryable)
			if tt.wantStatus == "failed" {
				assert.Empty(t, task.ProviderTaskID)
			} else {
				assert.Equal(t, "accepted-despite-error", task.ProviderTaskID)
			}
			_, e = manager.create("kie", request)
			require.Nil(t, e)
			require.NoError(t, manager.runOnce(context.Background()))
			assert.Equal(t, int32(1), submits.Load())
			if tt.wantStatus == "running" {
				assert.Equal(t, int32(1), polls.Load())
			} else {
				assert.Zero(t, polls.Load())
			}
		})
	}
}

func TestAPIMartAsyncExplicitChannelRejectionPreservesAcceptanceEvidence(t *testing.T) {
	for _, tt := range []struct {
		status             int
		body               string
		wantID             string
		retryable, unknown bool
	}{
		{402, `{}`, "", true, false}, {200, `{"error":{"code":402}}`, "", true, false},
		{400, `{}`, "", false, false}, {500, `{}`, "", false, true},
		{402, `{"data":[{"task_id":"task_accepted"}]}`, "task_accepted", false, false},
		{500, `{"data":[{"task_id":"task_accepted"}]}`, "task_accepted", false, false},
		{402, `{"data":[{"task_id":"invalid/id"}]}`, "", false, true},
	} {
		t.Run(strconv.Itoa(tt.status)+tt.body, func(t *testing.T) {
			var submits atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				submits.Add(1)
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			}))
			defer upstream.Close()
			p := &APIMart{BaseURL: upstream.URL, Client: upstream.Client()}
			id, e := p.SubmitTask(context.Background(), &AsyncRequest{JobID: "job", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
			assert.Equal(t, tt.wantID, id)
			if tt.wantID != "" {
				require.Nil(t, e)
			} else {
				require.NotNil(t, e)
				assert.Equal(t, tt.retryable, e.Retryable)
				assert.Equal(t, tt.unknown, e.Unknown)
			}
			assert.Equal(t, int32(1), submits.Load())
		})
	}
}

func TestAsyncUnknownSurvivesRetentionAndRestart(t *testing.T) {
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 2, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	routes := map[string]Route{"kie": {AsyncProvider: &Kie{}, Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	manager, err := openAsyncManager(config, routes, &http.Client{}, time.Millisecond)
	require.NoError(t, err)
	request := &AsyncRequest{JobID: "unknown-retention", Model: "gpt-image-2.5-flare", Prompt: "杯子", Size: "1:1", Resolution: "1k"}
	task, apiErr := manager.create("kie", request)
	require.Nil(t, apiErr)
	require.NoError(t, manager.db.Model(task).Updates(map[string]any{"status": "unknown", "updated_at": time.Now().Add(-25 * time.Hour).Unix()}).Error)
	require.NoError(t, manager.cleanup())
	manager.Close()
	resumed, err := openAsyncManager(config, routes, &http.Client{}, time.Millisecond)
	require.NoError(t, err)
	defer resumed.Close()
	current, err := resumed.get("kie", request.JobID)
	require.NoError(t, err)
	assert.Equal(t, "unknown", current.Status)
	assert.False(t, current.Expired)
	assert.NotEmpty(t, storedPayload(t, resumed, current.Key))
	replay, e := resumed.create("kie", request)
	require.Nil(t, e)
	assert.Equal(t, current.Key, replay.Key)
	assert.Equal(t, "unknown", replay.Status)
}

func TestAsyncCleanupDropsOnlyInputsOfTimedOutUnknown(t *testing.T) {
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		w.WriteHeader(500)
	}))
	defer upstream.Close()
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 4, MaxPending: 8, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	routes := map[string]Route{"kie": {AsyncProvider: &Kie{BaseURL: upstream.URL, Client: upstream.Client()}, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	manager, err := openAsyncManager(config, routes, &http.Client{}, time.Millisecond)
	require.NoError(t, err)
	past := time.Now().Add(-time.Minute).Unix()
	cases := []struct {
		id, status, providerID string
		deadline               int64
		dropped                bool
	}{
		{"timed-out", "unknown", "upstream-task", past, true},
		{"timed-out-without-id", "unknown", "", past, true},
		{"still-tracked", "unknown", "upstream-task", time.Now().Add(time.Hour).Unix(), false},
		// 过了时限但尚未被推进成终态的任务，仍由推进循环决定去向。
		{"not-yet-advanced", "running", "upstream-task", past, false},
	}
	request := func(id string) *AsyncRequest {
		return &AsyncRequest{JobID: id, Model: "gpt-image-2.5-flare", Prompt: "杯子", Size: "1:1", Resolution: "1k"}
	}
	before := map[string]asyncTask{}
	for _, tc := range cases {
		task, e := manager.create("kie", request(tc.id))
		require.Nil(t, e)
		require.NoError(t, manager.db.Model(task).UpdateColumns(map[string]any{"status": tc.status, "provider_task_id": tc.providerID, "error_code": "image_task_timeout", "deadline_at": tc.deadline, "updated_at": past}).Error)
		stored, err := manager.get("kie", tc.id)
		require.NoError(t, err)
		before[tc.id] = *stored
	}
	require.NoError(t, manager.cleanup())
	for _, tc := range cases {
		current, err := manager.get("kie", tc.id)
		require.NoError(t, err)
		assert.Equal(t, before[tc.id], *current, "%s 除 payload 外不得改动", tc.id)
		assert.Equal(t, tc.dropped, storedPayload(t, manager, current.Key) == nil, tc.id)
	}

	require.NoError(t, manager.db.Where("job_id IN ?", []string{"still-tracked", "not-yet-advanced"}).Delete(&asyncTask{}).Error)
	require.NoError(t, manager.Close())
	resumed, err := openAsyncManager(config, routes, &http.Client{}, time.Millisecond)
	require.NoError(t, err)
	defer resumed.Close()
	server := &Server{Routes: routes, Async: resumed}
	for _, id := range []string{"timed-out", "timed-out-without-id"} {
		replay, e := resumed.create("kie", request(id))
		require.Nil(t, e)
		assert.Equal(t, "unknown", replay.Status)
		changed := request(id)
		changed.Prompt = "猫"
		_, e = resumed.create("kie", changed)
		require.NotNil(t, e)
		assert.Equal(t, "image_task_conflict", e.Code)
		for path, code := range map[string]int{"": 200, "/result": 409} {
			r := httptest.NewRequest("GET", "/kie/v1/image-tasks/"+id+path, nil)
			r.Header.Set("Authorization", "Bearer key")
			w := httptest.NewRecorder()
			server.ServeHTTP(w, r)
			assert.Equal(t, code, w.Code, w.Body.String())
		}
	}
	require.NoError(t, resumed.runOnce(context.Background()))
	assert.Zero(t, upstreamCalls.Load())
	var count int64
	require.NoError(t, resumed.db.Model(&asyncTask{}).Count(&count).Error)
	assert.Equal(t, int64(2), count)
}

// 升级前结束的任务仍带参考图原文；整批读进内存会超过服务上限，清理被杀后永远重来。
func TestAsyncCleanupDoesNotLoadStoredInputs(t *testing.T) {
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 2, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	manager, err := openAsyncManager(config, map[string]Route{}, &http.Client{}, time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	const size = 4 << 20
	for _, key := range []string{"a", "b", "c", "d"} {
		require.NoError(t, manager.db.Create(&asyncTask{Key: key, Status: "succeeded", Payload: make([]byte, size)}).Error)
		require.NoError(t, manager.db.Create(&asyncTask{Key: "unknown-" + key, Status: "unknown", Payload: make([]byte, size), DeadlineAt: time.Now().Add(-time.Minute).Unix()}).Error)
	}
	require.NoError(t, manager.db.Model(&asyncTask{}).Where("1 = 1").UpdateColumn("updated_at", time.Now().Add(-25*time.Hour).Unix()).Error)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.NoError(t, manager.cleanup())
	runtime.ReadMemStats(&after)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(size))
	var remaining, expired int64
	require.NoError(t, manager.db.Model(&asyncTask{}).Where("payload IS NOT NULL").Count(&remaining).Error)
	assert.Zero(t, remaining)
	require.NoError(t, manager.db.Model(&asyncTask{}).Where("expired = ?", true).Count(&expired).Error)
	assert.Equal(t, int64(4), expired)
}

func TestAsyncStatusAndResultDoNotLoadStoredInputs(t *testing.T) {
	routes := map[string]Route{"kie": {AsyncProvider: &Kie{}, Token: "key"}}
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 2, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, &http.Client{}, time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	const size = 4 << 20
	picture := asyncPicture(t, 64, 64)
	key := asyncTaskKey("kie", "big")
	require.NoError(t, manager.writeResult(key, picture))
	require.NoError(t, manager.db.Create(&asyncTask{Key: key, JobID: "big", Route: "kie", Status: "succeeded", Payload: make([]byte, size), ResultHash: fmt.Sprintf("%x", sha256.Sum256(picture)), OutputFormat: "png"}).Error)
	server := &Server{Routes: routes, Async: manager}
	for _, path := range []string{"/kie/v1/image-tasks/big", "/kie/v1/image-tasks/big/result"} {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer key")
		w := httptest.NewRecorder()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		server.ServeHTTP(w, r)
		runtime.ReadMemStats(&after)
		require.Equal(t, 200, w.Code, w.Body.String())
		assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(size), path)
		if strings.HasSuffix(path, "/result") {
			assert.Equal(t, picture, w.Body.Bytes())
		} else {
			assert.Equal(t, "succeeded", gjson.Get(w.Body.String(), "status").String())
		}
	}
}

// 出口带宽紧张时一次上传或下载要几十秒，期间已受理的任务仍须查到上游结果。
func TestAsyncPollingContinuesWhileTransfersAreStuck(t *testing.T) {
	submitting := make(chan struct{})
	provider := &Kie{BaseURL: "https://kie.example", Client: &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost {
			close(submitting)
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		body := `{"code":200,"data":{"taskId":"up-accepted","state":"success","resultJson":"{\"resultUrls\":[\"https://cdn.example/output.png\"]}"}}`
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}}
	routes := map[string]Route{"kie": {AsyncProvider: provider, Token: "key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 4, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, &http.Client{}, time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	_, problem := manager.create("kie", &AsyncRequest{JobID: "stuck", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
	require.Nil(t, problem)
	manager.Start()
	select {
	case <-submitting:
	case <-time.After(10 * time.Second):
		t.Fatal("任务未提交")
	}
	now := time.Now().Unix()
	require.NoError(t, manager.db.Create(&asyncTask{Key: asyncTaskKey("kie", "accepted"), JobID: "accepted", Route: "kie", Status: "running", ProviderTaskID: "up-accepted", CreatedAt: now, UpdatedAt: now, DeadlineAt: now + 3600}).Error)
	require.Eventually(t, func() bool {
		task, err := manager.get("kie", "accepted")
		return err == nil && task.Status == "downloading"
	}, 10*time.Second, 5*time.Millisecond)
	stuck, err := manager.get("kie", "stuck")
	require.NoError(t, err)
	assert.Equal(t, "submitting", stuck.Status)
}

// 查询每隔几秒就有一次，不能每次都把数 MB 参考图读出来再写回去；参考图要留到终态才清。
func TestAsyncPollingNeitherLoadsNorDropsStoredInputs(t *testing.T) {
	polls := 0
	provider := &Kie{BaseURL: "https://kie.example", Client: &http.Client{Transport: testTransport(func(*http.Request) (*http.Response, error) {
		polls++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"code":200,"data":{"taskId":"up","state":"generating"}}`))}, nil
	})}}
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 2, TaskTimeoutSeconds: 3600, RetentionHours: 24}, map[string]Route{"kie": {AsyncProvider: provider}}, &http.Client{}, time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	manager.lastCleanup = time.Now()
	const size = 4 << 20
	key := asyncTaskKey("kie", "big")
	require.NoError(t, manager.db.Create(&asyncTask{Key: key, JobID: "big", Route: "kie", Status: "unknown", ProviderTaskID: "up", Payload: make([]byte, size), DeadlineAt: time.Now().Add(time.Hour).Unix()}).Error)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.NoError(t, manager.runOnce(context.Background()))
	runtime.ReadMemStats(&after)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(size))
	task, err := manager.get("kie", "big")
	require.NoError(t, err)
	assert.Equal(t, "running", task.Status)
	assert.Equal(t, 1, polls)
	assert.Len(t, storedPayload(t, manager, key), size)
}

func TestSunburstAndFlareAcceptEveryResolutionWithoutDiscardingOutputOptions(t *testing.T) {
	for _, family := range []string{"sunburst", "flare"} {
		for _, resolution := range []string{"1k", "2k", "4k"} {
			for _, format := range []string{"", "png", "jpeg"} {
				request := &AsyncRequest{JobID: "policy-test", Model: "gpt-image-2.5-" + family, Prompt: "杯子", Size: "1:1", Resolution: resolution, OutputFormat: format}
				require.Nil(t, (&Kie{}).ValidateTask(request), "%s/%s/%s", family, resolution, format)
				require.Nil(t, (&APIMart{}).ValidateTask(request))
				assert.Equal(t, format, request.OutputFormat)
			}
		}
	}
}

func TestHealthzReflectsTaskStoreReadability(t *testing.T) {
	manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, map[string]Route{}, resultClient(), time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()
	server := &Server{Slots: make(chan struct{}, 1), Async: manager}
	healthz := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		return w
	}

	w := healthz()
	assert.Equal(t, http.StatusOK, w.Code)
	assert.True(t, gjson.Get(w.Body.String(), "ok").Bool())
	assert.Equal(t, "ok", gjson.Get(w.Body.String(), "task_store").String())
	assert.Positive(t, gjson.Get(w.Body.String(), "started_at").Int())

	// 占住唯一连接，模拟清理等长操作。
	busy := manager.db.Begin()
	require.NoError(t, busy.Error)
	began := time.Now()
	w = healthz()
	assert.Less(t, time.Since(began), taskStoreCheckTimeout+2*time.Second)
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.False(t, gjson.Get(w.Body.String(), "ok").Bool())
	assert.Equal(t, "unavailable", gjson.Get(w.Body.String(), "task_store").String())
	assert.Positive(t, gjson.Get(w.Body.String(), "started_at").Int())

	require.NoError(t, busy.Rollback().Error)
	assert.Equal(t, http.StatusOK, healthz().Code)
}

func TestHealthzWithoutAsyncTasksDoesNotReportTaskStore(t *testing.T) {
	w := httptest.NewRecorder()
	(&Server{Slots: make(chan struct{}, 1)}).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.False(t, gjson.Get(w.Body.String(), "task_store").Exists())
}

func TestAsyncUpstreamRejectPreservesSanitizedStatusAndMessage(t *testing.T) {
	cases := []struct {
		name           string
		httpStatus     int
		body           string
		wantStatus     int
		wantRetryable  bool
		wantContains   string
		wantNotContain []string
		wantTruncated  bool
	}{
		{
			name:           "APIMart HTTP 402 脱敏 sk 密钥",
			httpStatus:     402,
			body:           `{"error":{"message":"余额不足，请充值 sk-abcdefgh12345678","code":402}}`,
			wantStatus:     402,
			wantRetryable:  true,
			wantContains:   "余额不足",
			wantNotContain: []string{"sk-abcdefgh12345678"},
		},
		{
			name:           "APIMart HTTP 200 带 body error.code 429",
			httpStatus:     200,
			body:           `{"error":{"code":429,"msg":"请求过多  Bearer top-secret-token  api_key=raw123"}}`,
			wantStatus:     429,
			wantRetryable:  true,
			wantContains:   "请求过多",
			wantNotContain: []string{"top-secret-token", "raw123"},
		},
		{
			name:           "超长响应体截断并去除渠道 Key",
			httpStatus:     403,
			body:           "upstream-secret-key " + strings.Repeat("限流提示", 80),
			wantStatus:     403,
			wantRetryable:  true,
			wantContains:   "*** 限流提示",
			wantNotContain: []string{"upstream-secret-key"},
			wantTruncated:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.httpStatus)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer upstream.Close()
			provider := &APIMart{BaseURL: upstream.URL + "/v1", Key: "upstream-secret-key", Client: upstream.Client()}
			routes := map[string]Route{"apimart": {AsyncProvider: provider, Token: "route-key", Models: map[string]bool{"gpt-image-2.5-sunburst": true}}}
			config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 5, TaskTimeoutSeconds: 3600, RetentionHours: 24}
			manager, err := openAsyncManager(config, routes, upstream.Client(), time.Millisecond)
			require.NoError(t, err)
			defer manager.Close()
			server := &Server{Routes: routes, Slots: make(chan struct{}, 1), Async: manager}

			createReq := httptest.NewRequest(http.MethodPost, "/apimart/v1/image-tasks", strings.NewReader(`{"job_id":"job-reject","model":"gpt-image-2.5-sunburst","prompt":"杯子","size":"1:1","resolution":"1k"}`))
			createReq.Header.Set("Authorization", "Bearer route-key")
			cw := httptest.NewRecorder()
			server.ServeHTTP(cw, createReq)
			require.Equal(t, http.StatusAccepted, cw.Code, cw.Body.String())

			require.NoError(t, manager.runOnce(context.Background()))

			getReq := httptest.NewRequest(http.MethodGet, "/apimart/v1/image-tasks/job-reject", nil)
			getReq.Header.Set("Authorization", "Bearer route-key")
			gw := httptest.NewRecorder()
			server.ServeHTTP(gw, getReq)
			require.Equal(t, http.StatusOK, gw.Code, gw.Body.String())

			res := gw.Body.Bytes()
			assert.Equal(t, "failed", gjson.GetBytes(res, "status").String())
			assert.Equal(t, "apimart_submit_rejected", gjson.GetBytes(res, "error_code").String())
			assert.Equal(t, tc.wantRetryable, gjson.GetBytes(res, "retryable").Bool())
			assert.Equal(t, int64(tc.wantStatus), gjson.GetBytes(res, "upstream_status").Int())
			msg := gjson.GetBytes(res, "upstream_message").String()
			assert.Contains(t, msg, tc.wantContains)
			for _, forbidden := range tc.wantNotContain {
				assert.NotContains(t, msg, forbidden)
			}
			if tc.wantTruncated {
				assert.LessOrEqual(t, len([]rune(msg)), 200)
				assert.True(t, strings.HasSuffix(msg, "…"), msg)
			}
		})
	}
}

func TestExtractUpstreamMessagePathsAndRedaction(t *testing.T) {
	cases := []struct {
		name   string
		body   string
		apiKey string
		want   string
	}{
		{name: "error.message 优先", body: `{"error":{"message":"主错","msg":"次错"},"message":"顶层"}`, want: "主错"},
		{name: "error.msg 次之", body: `{"error":{"msg":"内层消息"},"message":"顶层"}`, want: "内层消息"},
		{name: "message 字段", body: `{"message":"顶层消息","msg":"短消息"}`, want: "顶层消息"},
		{name: "msg 字段", body: `{"msg":"渠道余额不足","detail":"详情"}`, want: "渠道余额不足"},
		{name: "detail 字段", body: `{"detail":"服务不可用","error":"字符串错"}`, want: "服务不可用"},
		{name: "error 字符串", body: `{"error":"invalid quota"}`, want: "invalid quota"},
		{name: "error 为对象时回退原始响应体", body: `{"error":{"code":429}}`, want: `{"error":{"code":429}}`},
		{name: "自然语言 Token quota exceeded 不误伤", body: `{"error":{"message":"Token quota exceeded"}}`, want: "Token quota exceeded"},
		{name: "自然语言 Insufficient token balance 不误伤", body: `{"error":{"message":"Insufficient token balance"}}`, want: "Insufficient token balance"},
		{name: "自然语言 Invalid api_key provided 不误伤", body: `{"error":{"message":"Invalid api_key provided"}}`, want: "Invalid api_key provided"},
		{name: "JSON 原文回退抹除 api_key 且保留后续字段", body: `{"api_key":"abc123xyz","error":{"message":"bad"}`, want: `{"api_key":"***","error":{"message":"bad"}`},
		{name: "合法 JSON 无消息字段回退原文并保留结构", body: `{"api_key":"abc123xyz","error":{"code":401}}`, want: `{"api_key":"***","error":{"code":401}}`},
		{name: "Authorization Bearer 与大小写 sk 前缀脱敏", body: `Authorization: Bearer abc.def SK-ABCDEFGH1234 sk_live_abcdefgh1234 Basic dXNlcjpwYXNz`, want: `Authorization: Bearer *** *** *** Basic ***`},
		{name: "压缩空白与密钥脱敏", body: "  bad\n\tBearer abc.123  secret: mysec  token=\"tok99\"  k-plain  ", apiKey: "k-plain", want: "bad Bearer *** secret: *** token=\"***\" ***"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, extractUpstreamMessage([]byte(tc.body), tc.apiKey))
		})
	}

	t.Run("超过 64 KiB 的响应体只处理前缀并安全回退截断", func(t *testing.T) {
		oversized := `{"api_key":"abc123xyz","pad":"` + strings.Repeat("a", maxUpstreamMessageBodyBytes+1024) + `","error":{"message":"unreachable"}}`
		got := extractUpstreamMessage([]byte(oversized), "")
		assert.NotContains(t, got, "abc123xyz")
		assert.True(t, strings.HasPrefix(got, `{"api_key":"***","pad":"`))
		assert.LessOrEqual(t, len([]rune(got)), 200)
		assert.True(t, strings.HasSuffix(got, "…"))
	})
}

func TestKieSub2APIAndUploadRejectPreserveUpstreamDetails(t *testing.T) {
	picture := asyncPicture(t, 64, 64)
	t.Run("Kie HTTP 200 业务码 402", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, `{"code":402,"msg":"credits insufficient"}`)
		}))
		defer upstream.Close()
		p := &Kie{BaseURL: upstream.URL, Key: "kie-key", Client: upstream.Client()}
		_, e := p.SubmitTask(context.Background(), &AsyncRequest{JobID: "j1", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
		require.NotNil(t, e)
		assert.Equal(t, "kie_submit_rejected", e.Code)
		assert.True(t, e.Retryable)
		assert.Equal(t, 402, e.UpstreamStatus)
		assert.Equal(t, "credits insufficient", e.UpstreamMessage)
	})

	t.Run("参考图上传被上游拒绝", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(403)
			_, _ = io.WriteString(w, `{"error":{"message":"upload forbidden"}}`)
		}))
		defer upstream.Close()
		input := "data:image/png;base64," + base64.StdEncoding.EncodeToString(picture)
		_, e := uploadAsyncInput(context.Background(), upstream.Client(), upstream.URL+"/uploads/images", "k", input, false)
		require.NotNil(t, e)
		assert.Equal(t, "image_upload_failed", e.Code)
		assert.True(t, e.Retryable)
		assert.Equal(t, 403, e.UpstreamStatus)
		assert.Equal(t, "upload forbidden", e.UpstreamMessage)
	})

	t.Run("Sub2API 429 拒单保留上游原话", func(t *testing.T) {
		m, _, r := sub2apiFixture(t, testTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 429, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"rate limit exceeded"}}`))}, nil
		}))
		_, e := m.create("sub", r)
		require.Nil(t, e)
		require.NoError(t, m.runOnce(context.Background()))
		m.subCalls.Wait()
		task, err := m.get("sub", r.JobID)
		require.NoError(t, err)
		assert.Equal(t, "failed", task.Status)
		assert.True(t, task.Retryable)
		assert.Equal(t, 429, task.UpstreamStatus)
		assert.Equal(t, "rate limit exceeded", task.UpstreamMessage)
	})
}

func TestKie26MapsModelsForwardsOptionsAndValidatesRatios(t *testing.T) {
	refPicture := asyncPicture(t, 128, 128)
	maskPicture := asyncPicture(t, 64, 64)
	refDataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(refPicture)
	maskDataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(maskPicture)

	t.Run("2.6 四种模型映射与基础字段", func(t *testing.T) {
		var seenModels []string
		var uploads atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/file-stream-upload":
				uploads.Add(1)
				_, _ = io.WriteString(w, `{"success":true,"code":200,"data":{"downloadUrl":"https://files.example/ref26.png"}}`)
			case "/api/v1/jobs/createTask":
				b, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				model := gjson.GetBytes(b, "model").String()
				seenModels = append(seenModels, model)
				expectedRes := "1K"
				if strings.Contains(model, "sunburst") {
					expectedRes = "4K"
				}
				assert.Equal(t, expectedRes, gjson.GetBytes(b, "input.resolution").String())
				assert.Equal(t, "5:4", gjson.GetBytes(b, "input.aspect_ratio").String())
				if strings.Contains(model, "image-to-image") {
					assert.Equal(t, "https://files.example/ref26.png", gjson.GetBytes(b, "input.input_urls.0").String())
				} else {
					assert.False(t, gjson.GetBytes(b, "input.input_urls").Exists())
				}
				_, _ = io.WriteString(w, `{"code":200,"data":{"taskId":"kie26_abc"}}`)
			default:
				t.Errorf("意外请求 %s", r.URL.Path)
				w.WriteHeader(404)
			}
		}))
		defer upstream.Close()
		provider := &Kie{BaseURL: upstream.URL, UploadBaseURL: upstream.URL, Key: "supplier-key", Client: upstream.Client()}
		for _, family := range []string{"flare", "sunburst"} {
			for _, edit := range []bool{false, true} {
				res := "1k"
				if family == "sunburst" {
					res = "4k"
				}
				req := &AsyncRequest{JobID: "job26", Model: "gpt-image-2.6-" + family, Prompt: "杯子", Size: "5:4", Resolution: res}
				if edit {
					req.ImageURLs = []string{refDataURL}
				}
				require.Nil(t, provider.ValidateTask(req))
				id, err := provider.SubmitTask(context.Background(), req)
				require.Nil(t, err)
				assert.Equal(t, "kie26_abc", id)
			}
		}
		assert.Equal(t, []string{
			"gpt-image-2-6/flare-text-to-image",
			"gpt-image-2-6/flare-image-to-image",
			"gpt-image-2-6/sunburst-text-to-image",
			"gpt-image-2-6/sunburst-image-to-image",
		}, seenModels)
		assert.Equal(t, int32(2), uploads.Load())
	})

	t.Run("2.6 新参数透传与蒙版上传", func(t *testing.T) {
		var payloads [][]byte
		var uploadedFiles [][]byte
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/file-stream-upload":
				require.NoError(t, r.ParseMultipartForm(1<<20))
				defer r.MultipartForm.RemoveAll()
				f, _, err := r.FormFile("file")
				require.NoError(t, err)
				defer f.Close()
				b, err := io.ReadAll(f)
				require.NoError(t, err)
				uploadedFiles = append(uploadedFiles, b)
				url := fmt.Sprintf("https://files.example/upload-%d.png", len(uploadedFiles))
				_, _ = io.WriteString(w, `{"success":true,"code":200,"data":{"downloadUrl":"`+url+`"}}`)
			case "/api/v1/jobs/createTask":
				b, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				payloads = append(payloads, b)
				_, _ = io.WriteString(w, `{"code":200,"data":{"taskId":"kie26_opt"}}`)
			default:
				t.Errorf("意外请求 %s", r.URL.Path)
				w.WriteHeader(404)
			}
		}))
		defer upstream.Close()
		provider := &Kie{BaseURL: upstream.URL, UploadBaseURL: upstream.URL, Key: "supplier-key", Client: upstream.Client()}

		compression := 80
		webpReq := &AsyncRequest{
			JobID:             "job26-webp",
			Model:             "gpt-image-2.6-sunburst",
			Prompt:            "杯子",
			Size:              "5:4",
			Resolution:        "2k",
			Quality:           "xhigh",
			OutputFormat:      "webp",
			OutputCompression: &compression,
		}
		id, err := provider.SubmitTask(context.Background(), webpReq)
		require.Nil(t, err)
		assert.Equal(t, "kie26_opt", id)

		maskReq := &AsyncRequest{
			JobID:        "job26-mask",
			Model:        "gpt-image-2.6-sunburst",
			Prompt:       "换背景",
			Size:         "3:1",
			Resolution:   "2k",
			Quality:      "xhigh",
			OutputFormat: "png",
			Background:   "transparent",
			ImageURLs:    []string{refDataURL},
			MaskURL:      maskDataURL,
		}
		id, err = provider.SubmitTask(context.Background(), maskReq)
		require.Nil(t, err)
		assert.Equal(t, "kie26_opt", id)

		require.Len(t, payloads, 2)
		assert.Equal(t, "xhigh", gjson.GetBytes(payloads[0], "input.quality").String())
		assert.Equal(t, "webp", gjson.GetBytes(payloads[0], "input.output_format").String())
		assert.Equal(t, int64(80), gjson.GetBytes(payloads[0], "input.output_compression").Int())
		assert.False(t, gjson.GetBytes(payloads[0], "input.mask_url").Exists())

		require.Len(t, uploadedFiles, 2)
		assert.Equal(t, refPicture, uploadedFiles[0])
		assert.Equal(t, maskPicture, uploadedFiles[1])
		assert.Equal(t, "gpt-image-2-6/sunburst-image-to-image", gjson.GetBytes(payloads[1], "model").String())
		assert.Equal(t, "transparent", gjson.GetBytes(payloads[1], "input.background").String())
		assert.Equal(t, "png", gjson.GetBytes(payloads[1], "input.output_format").String())
		assert.Equal(t, "https://files.example/upload-1.png", gjson.GetBytes(payloads[1], "input.input_urls.0").String())
		assert.Equal(t, "https://files.example/upload-2.png", gjson.GetBytes(payloads[1], "input.mask_url").String())
	})

	t.Run("2.6 蒙版上传失败返回可改投错误且不提交生成", func(t *testing.T) {
		var uploads, submits atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/file-stream-upload":
				if uploads.Add(1) == 1 {
					_, _ = io.WriteString(w, `{"success":true,"code":200,"data":{"downloadUrl":"https://files.example/ref.png"}}`)
					return
				}
				w.WriteHeader(502)
				_, _ = io.WriteString(w, `{"msg":"upload failed"}`)
			case "/api/v1/jobs/createTask":
				submits.Add(1)
				w.WriteHeader(500)
			}
		}))
		defer upstream.Close()
		provider := &Kie{BaseURL: upstream.URL, UploadBaseURL: upstream.URL, Key: "supplier-key", Client: upstream.Client()}
		req := &AsyncRequest{JobID: "job26-mask-fail", Model: "gpt-image-2.6-flare", Prompt: "杯子", Size: "1:1", Resolution: "1k", ImageURLs: []string{refDataURL}, MaskURL: maskDataURL}
		_, e := provider.SubmitTask(context.Background(), req)
		require.NotNil(t, e)
		assert.Equal(t, "image_upload_failed", e.Code)
		assert.True(t, e.Retryable)
		assert.Equal(t, int32(2), uploads.Load())
		assert.Zero(t, submits.Load())
	})

	t.Run("2.6 比例校验", func(t *testing.T) {
		provider := &Kie{}
		for _, ratio := range []string{"5:4", "3:1"} {
			req := &AsyncRequest{JobID: "job26-ratio", Model: "gpt-image-2.6-flare", Prompt: "杯子", Size: ratio, Resolution: "1k"}
			assert.Nil(t, provider.ValidateTask(req), ratio)
		}
		rejected := &AsyncRequest{JobID: "job26-ratio", Model: "gpt-image-2.6-flare", Prompt: "杯子", Size: "27:16", Resolution: "1k"}
		e := provider.ValidateTask(rejected)
		require.NotNil(t, e)
		assert.Equal(t, "unsupported_image_options", e.Code)
		assert.True(t, e.Retryable)
	})
}

func TestRequestNeverSent(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		want       bool
		wantReason string
	}{
		{
			name:       "DNSError",
			err:        &net.DNSError{Err: "no such host", Name: "api.kie.ai", IsNotFound: true},
			want:       true,
			wantReason: "域名解析失败",
		},
		{
			name: "包装在 url.Error 与 dial OpError 里的 DNSError",
			err: &url.Error{
				Op:  "Post",
				URL: "https://api.kie.ai/api/v1/jobs/createTask",
				Err: &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "api.kie.ai", IsNotFound: true}},
			},
			want:       true,
			wantReason: "域名解析失败",
		},
		{
			name:       "dial OpError 包 ECONNREFUSED",
			err:        &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}},
			want:       true,
			wantReason: "连接被拒绝",
		},
		{
			name:       "dial OpError 超时",
			err:        &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded},
			want:       true,
			wantReason: "连接超时",
		},
		{
			name:       "proxyconnect OpError",
			err:        &net.OpError{Op: "proxyconnect", Net: "tcp", Err: errors.New("proxy refused")},
			want:       true,
			wantReason: "代理连接失败",
		},
		{
			name:       "TLS 证书校验错误",
			err:        &tls.CertificateVerificationError{Err: errors.New("x509: certificate signed by unknown authority")},
			want:       true,
			wantReason: "TLS 证书校验失败",
		},
		{
			name: "io.ErrUnexpectedEOF",
			err:  io.ErrUnexpectedEOF,
			want: false,
		},
		{
			name: "非 dial 的 context.DeadlineExceeded",
			err:  &url.Error{Op: "Post", URL: "https://api.kie.ai/api/v1/jobs/createTask", Err: context.DeadlineExceeded},
			want: false,
		},
		{
			name: "read OpError",
			err:  &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET},
			want: false,
		},
		{
			name: "nil",
			err:  nil,
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, requestNeverSent(tc.err))
			if tc.want {
				assert.Equal(t, tc.wantReason, requestNeverSentReason(tc.err))
			}
		})
	}
}

func TestSubmitTaskUnreachableAndPostSendDisconnect(t *testing.T) {
	dnsFailClient := func(host string) *http.Client {
		return &http.Client{
			Transport: &http.Transport{
				Proxy: nil,
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					return nil, &net.OpError{
						Op:  "dial",
						Net: "tcp",
						Err: &net.DNSError{Err: "no such host", Name: host, IsNotFound: true},
					}
				},
			},
		}
	}

	t.Run("Kie DNS 失败判为明确未受理", func(t *testing.T) {
		p := &Kie{BaseURL: "https://api.kie.ai", Key: "kie-key", Client: dnsFailClient("api.kie.ai")}
		_, e := p.SubmitTask(context.Background(), &AsyncRequest{JobID: "kie-dns", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
		require.NotNil(t, e)
		assert.Equal(t, 502, e.Status)
		assert.Equal(t, "kie_submit_rejected", e.Code)
		assert.True(t, e.Retryable)
		assert.False(t, e.Unknown)
		assert.Equal(t, 0, e.UpstreamStatus)
		assert.Equal(t, "域名解析失败", e.UpstreamMessage)
		assert.NotContains(t, e.UpstreamMessage, "api.kie.ai")
	})

	t.Run("Kie 连接被拒判为明确未受理", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr := ln.Addr().String()
		require.NoError(t, ln.Close())

		p := &Kie{
			BaseURL: "http://" + addr,
			Key:     "kie-key",
			Client:  &http.Client{Transport: &http.Transport{Proxy: nil}},
		}
		_, e := p.SubmitTask(context.Background(), &AsyncRequest{JobID: "kie-refused", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
		require.NotNil(t, e)
		assert.Equal(t, 502, e.Status)
		assert.Equal(t, "kie_submit_rejected", e.Code)
		assert.True(t, e.Retryable)
		assert.False(t, e.Unknown)
		assert.Equal(t, 0, e.UpstreamStatus)
		assert.Equal(t, "连接被拒绝", e.UpstreamMessage)
		assert.NotContains(t, e.UpstreamMessage, addr)
	})

	t.Run("Kie 请求已发出后直接断开仍为提交结果未知", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			hj, ok := w.(http.Hijacker)
			require.True(t, ok)
			conn, _, err := hj.Hijack()
			require.NoError(t, err)
			_ = conn.Close()
		}))
		defer upstream.Close()

		p := &Kie{BaseURL: upstream.URL, Key: "kie-key", Client: upstream.Client()}
		_, e := p.SubmitTask(context.Background(), &AsyncRequest{JobID: "kie-hijack", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
		require.NotNil(t, e)
		assert.Equal(t, "image_submission_unknown", e.Code)
		assert.True(t, e.Unknown)
		assert.False(t, e.Retryable)
	})

	t.Run("APIMart DNS 失败判为明确未受理", func(t *testing.T) {
		p := &APIMart{BaseURL: "https://api.apimart.ai/v1", Key: "apimart-key", Client: dnsFailClient("api.apimart.ai")}
		_, e := p.SubmitTask(context.Background(), &AsyncRequest{JobID: "apimart-dns", Model: "gpt-image-2.5-sunburst", Prompt: "猫", Size: "1:1", Resolution: "1k"})
		require.NotNil(t, e)
		assert.Equal(t, 502, e.Status)
		assert.Equal(t, "apimart_submit_rejected", e.Code)
		assert.True(t, e.Retryable)
		assert.False(t, e.Unknown)
		assert.Equal(t, 0, e.UpstreamStatus)
		assert.Equal(t, "域名解析失败", e.UpstreamMessage)
		assert.NotContains(t, e.UpstreamMessage, "api.apimart.ai")
	})
}

func TestAsyncStoreKieSubmitDNSFailureMarksRetryableFailed(t *testing.T) {
	provider := &Kie{
		BaseURL: "https://api.kie.ai",
		Key:     "kie-key",
		Client: &http.Client{
			Transport: &http.Transport{
				Proxy: nil,
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					return nil, &net.OpError{
						Op:  "dial",
						Net: "tcp",
						Err: &net.DNSError{Err: "no such host", Name: "api.kie.ai", IsNotFound: true},
					}
				},
			},
		},
	}
	routes := map[string]Route{"kie": {AsyncProvider: provider, Token: "route-key", Models: map[string]bool{"gpt-image-2.5-flare": true}}}
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 5, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	manager, err := openAsyncManager(config, routes, resultClient(), time.Millisecond)
	require.NoError(t, err)
	defer manager.Close()

	_, apiErr := manager.create("kie", &AsyncRequest{JobID: "kie-dns-store", Model: "gpt-image-2.5-flare", Prompt: "猫", Size: "1:1", Resolution: "1k"})
	require.Nil(t, apiErr)
	require.NoError(t, manager.runOnce(context.Background()))

	task, err := manager.get("kie", "kie-dns-store")
	require.NoError(t, err)
	assert.Equal(t, "failed", task.Status)
	assert.True(t, task.Retryable)
	assert.Empty(t, task.ProviderTaskID)
	assert.Equal(t, "kie_submit_rejected", task.ErrorCode)
	assert.Equal(t, 0, task.UpstreamStatus)
	assert.Equal(t, "域名解析失败", task.UpstreamMessage)
}

func TestNanoBanana3ValidationAndProviderPayloads(t *testing.T) {
	refPicture := asyncPicture(t, 128, 128)
	maskPicture := asyncPicture(t, 64, 64)
	refDataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(refPicture)
	maskDataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(maskPicture)

	t.Run("validateAsyncRequest 接受 nano-banana-3 并拒绝未知模型", func(t *testing.T) {
		for _, size := range []string{"", "auto", "1:1", "3:2", "2:3", "4:3", "3:4", "5:4", "4:5", "16:9", "9:16", "21:9"} {
			req := &AsyncRequest{JobID: "nb3-ok", Model: "nano-banana-3", Prompt: "茶杯", Size: size, Resolution: "2k", OutputFormat: "png", Background: "opaque"}
			assert.Nil(t, validateAsyncRequest(req), size)
		}
		unknown := &AsyncRequest{JobID: "nb3-unknown", Model: "nano-banana-4", Prompt: "茶杯", Size: "1:1", Resolution: "1k"}
		err := validateAsyncRequest(unknown)
		require.NotNil(t, err)
		assert.Equal(t, "invalid_request_error", err.Code)
		assert.False(t, err.Retryable)
		assert.Contains(t, err.Message, "仅支持 GPT Image 2.5、2.6 与 Nano Banana 3")
	})

	t.Run("nb3 不支持的选项返回可重试 unsupported_image_options", func(t *testing.T) {
		fifteenRefs := make([]string, 15)
		for i := range fifteenRefs {
			fifteenRefs[i] = "https://cdn.example/ref.png"
		}
		compression := 80
		cases := []struct {
			name string
			req  AsyncRequest
		}{
			{name: "比例 2:1", req: AsyncRequest{JobID: "nb3-ratio", Model: "nano-banana-3", Prompt: "猫", Size: "2:1", Resolution: "1k"}},
			{name: "比例 3:1", req: AsyncRequest{JobID: "nb3-ratio3", Model: "nano-banana-3", Prompt: "猫", Size: "3:1", Resolution: "1k"}},
			{name: "output_compression", req: AsyncRequest{JobID: "nb3-c", Model: "nano-banana-3", Prompt: "猫", Size: "1:1", Resolution: "1k", OutputFormat: "jpeg", OutputCompression: &compression}},
			{name: "mask_url", req: AsyncRequest{JobID: "nb3-m", Model: "nano-banana-3", Prompt: "猫", Size: "1:1", Resolution: "1k", ImageURLs: []string{refDataURL}, MaskURL: maskDataURL}},
			{name: "webp", req: AsyncRequest{JobID: "nb3-w", Model: "nano-banana-3", Prompt: "猫", Size: "1:1", Resolution: "1k", OutputFormat: "webp"}},
			{name: "15 张参考图", req: AsyncRequest{JobID: "nb3-refs", Model: "nano-banana-3", Prompt: "猫", Size: "1:1", Resolution: "1k", ImageURLs: fifteenRefs}},
		}
		kie := &Kie{}
		apimart := &APIMart{}
		for _, tc := range cases {
			for _, check := range []struct {
				label string
				fn    func(*AsyncRequest) *AsyncError
			}{
				{"common", validateAsyncRequest},
				{"kie", kie.ValidateTask},
				{"apimart", apimart.ValidateTask},
			} {
				r := tc.req
				e := check.fn(&r)
				require.NotNil(t, e, "%s/%s", tc.name, check.label)
				assert.Equal(t, 400, e.Status, "%s/%s", tc.name, check.label)
				assert.Equal(t, "unsupported_image_options", e.Code, "%s/%s", tc.name, check.label)
				assert.True(t, e.Retryable, "%s/%s", tc.name, check.label)
			}
		}
		// 14 张参考图合法。
		ok14 := &AsyncRequest{JobID: "nb3-14", Model: "nano-banana-3", Prompt: "猫", Size: "1:1", Resolution: "1k", ImageURLs: fifteenRefs[:14]}
		assert.Nil(t, validateAsyncRequest(ok14))
		// apimartImageSize 对 nb3 仅接受 auto 及 10 个比例。
		_, err := apimartImageSize("nano-banana-3", "5:4")
		assert.NoError(t, err)
		_, err = apimartImageSize("nano-banana-3", "auto")
		assert.NoError(t, err)
		_, err = apimartImageSize("nano-banana-3", "2:1")
		assert.Error(t, err)
		_, err = apimartImageSize("nano-banana-3", "2048x1152")
		assert.Error(t, err)
	})

	t.Run("Kie nb3 请求体字段、image_input 与中文保原话后缀", func(t *testing.T) {
		var payloads [][]byte
		var uploads atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/file-stream-upload":
				uploads.Add(1)
				_, _ = io.WriteString(w, `{"success":true,"code":200,"data":{"downloadUrl":"https://files.example/nb3-ref.png"}}`)
			case "/api/v1/jobs/createTask":
				b, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				payloads = append(payloads, b)
				_, _ = io.WriteString(w, `{"code":200,"data":{"taskId":"kie_nb3_task"}}`)
			default:
				t.Errorf("意外请求 %s", r.URL.Path)
				w.WriteHeader(404)
			}
		}))
		defer upstream.Close()

		provider := &Kie{BaseURL: upstream.URL, UploadBaseURL: upstream.URL, Key: "kie-key", Client: upstream.Client()}

		t2i := &AsyncRequest{
			JobID:        "nb3-kie-t2i",
			Model:        "nano-banana-3",
			Prompt:       "海报标题写着：春日茶会",
			Size:         "16:9",
			Resolution:   "2k",
			Background:   "opaque",
			OutputFormat: "png",
		}
		id, e := provider.SubmitTask(context.Background(), t2i)
		require.Nil(t, e)
		assert.Equal(t, "kie_nb3_task", id)

		i2i := &AsyncRequest{
			JobID:        "nb3-kie-i2i",
			Model:        "nano-banana-3",
			Prompt:       "把文字改成：夏日冰茶",
			Size:         "4:5",
			Resolution:   "4k",
			OutputFormat: "jpeg",
			ImageURLs:    []string{refDataURL},
		}
		id, e = provider.SubmitTask(context.Background(), i2i)
		require.Nil(t, e)
		assert.Equal(t, "kie_nb3_task", id)

		require.Len(t, payloads, 2)
		assert.Equal(t, int32(1), uploads.Load())

		wantSuffix := "图中出现的所有文字必须与提示词原文一致，保持原有语言和文字（中文用简体汉字），不要翻译。"
		assert.Equal(t, "nano-banana-3", gjson.GetBytes(payloads[0], "model").String())
		assert.Equal(t, "海报标题写着：春日茶会\n\n"+wantSuffix, gjson.GetBytes(payloads[0], "input.prompt").String())
		assert.Equal(t, "16:9", gjson.GetBytes(payloads[0], "input.aspect_ratio").String())
		assert.Equal(t, "2K", gjson.GetBytes(payloads[0], "input.resolution").String())
		assert.Equal(t, "opaque", gjson.GetBytes(payloads[0], "input.background").String())
		assert.Equal(t, "png", gjson.GetBytes(payloads[0], "input.output_format").String())
		assert.False(t, gjson.GetBytes(payloads[0], "input.image_input").Exists())
		assert.False(t, gjson.GetBytes(payloads[0], "input.input_urls").Exists())
		assert.False(t, gjson.GetBytes(payloads[0], "input.quality").Exists())
		assert.False(t, gjson.GetBytes(payloads[0], "input.output_compression").Exists())
		assert.False(t, gjson.GetBytes(payloads[0], "input.mask_url").Exists())

		assert.Equal(t, "nano-banana-3", gjson.GetBytes(payloads[1], "model").String())
		assert.Equal(t, "把文字改成：夏日冰茶\n\n"+wantSuffix, gjson.GetBytes(payloads[1], "input.prompt").String())
		assert.Equal(t, "4:5", gjson.GetBytes(payloads[1], "input.aspect_ratio").String())
		assert.Equal(t, "4K", gjson.GetBytes(payloads[1], "input.resolution").String())
		assert.Equal(t, "jpeg", gjson.GetBytes(payloads[1], "input.output_format").String())
		assert.Equal(t, "https://files.example/nb3-ref.png", gjson.GetBytes(payloads[1], "input.image_input.0").String())
		assert.False(t, gjson.GetBytes(payloads[1], "input.input_urls").Exists())
		assert.False(t, gjson.GetBytes(payloads[1], "input.quality").Exists())
		assert.False(t, gjson.GetBytes(payloads[1], "input.output_compression").Exists())
		assert.False(t, gjson.GetBytes(payloads[1], "input.mask_url").Exists())
	})

	t.Run("APIMart nb3 请求体映射 gemini-nano-banana-3 且不追加提示词", func(t *testing.T) {
		var payload []byte
		var uploads atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/uploads/images":
				uploads.Add(1)
				_, _ = io.WriteString(w, `{"url":"https://files.example/apimart-nb3.png"}`)
			case "/images/generations":
				b, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				payload = b
				_, _ = io.WriteString(w, `{"data":[{"task_id":"task_apimart_nb3"}]}`)
			default:
				t.Errorf("意外请求 %s", r.URL.Path)
				w.WriteHeader(404)
			}
		}))
		defer upstream.Close()

		provider := &APIMart{BaseURL: upstream.URL, Key: "apimart-key", Client: upstream.Client()}
		req := &AsyncRequest{
			JobID:        "nb3-apimart",
			Model:        "nano-banana-3",
			Prompt:       "海报标题写着：春日茶会",
			Size:         "16:9",
			Resolution:   "4k",
			Background:   "opaque",
			OutputFormat: "png",
			ImageURLs:    []string{refDataURL},
		}
		id, e := provider.SubmitTask(context.Background(), req)
		require.Nil(t, e)
		assert.Equal(t, "task_apimart_nb3", id)
		assert.Equal(t, int32(1), uploads.Load())
		require.NotEmpty(t, payload)

		assert.Equal(t, "gemini-nano-banana-3", gjson.GetBytes(payload, "model").String())
		assert.Equal(t, "海报标题写着：春日茶会", gjson.GetBytes(payload, "prompt").String())
		assert.Equal(t, "16:9", gjson.GetBytes(payload, "size").String())
		assert.Equal(t, "4k", gjson.GetBytes(payload, "resolution").String())
		assert.Equal(t, int64(1), gjson.GetBytes(payload, "n").Int())
		assert.Equal(t, "opaque", gjson.GetBytes(payload, "background").String())
		assert.Equal(t, "png", gjson.GetBytes(payload, "output_format").String())
		assert.Equal(t, "https://files.example/apimart-nb3.png", gjson.GetBytes(payload, "image_urls.0").String())
		assert.False(t, gjson.GetBytes(payload, "quality").Exists())
		assert.False(t, gjson.GetBytes(payload, "output_compression").Exists())
		assert.False(t, gjson.GetBytes(payload, "mask_url").Exists())
	})

	t.Run("nb3 接受合法 quality 且不发给 APIMart 与 Kie 上游，非法 quality 仍拒绝", func(t *testing.T) {
		kie := &Kie{}
		apimart := &APIMart{}
		for _, q := range []string{"auto", "low", "medium", "high", "xhigh", "max"} {
			req := AsyncRequest{JobID: "nb3-q-" + q, Model: "nano-banana-3", Prompt: "猫", Size: "1:1", Resolution: "4k", Quality: q}
			assert.Nil(t, validateAsyncRequest(&req), q)
			assert.Nil(t, kie.ValidateTask(&req), q)
			assert.Nil(t, apimart.ValidateTask(&req), q)
		}
		bad := &AsyncRequest{JobID: "nb3-q-bad", Model: "nano-banana-3", Prompt: "猫", Size: "1:1", Resolution: "4k", Quality: "ultra"}
		badErr := validateAsyncRequest(bad)
		require.NotNil(t, badErr)
		assert.Equal(t, 400, badErr.Status)
		assert.Equal(t, "invalid_request_error", badErr.Code)
		assert.False(t, badErr.Retryable)

		var apimartPayload, kiePayload []byte
		apimartUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.Equal(t, "/images/generations", r.URL.Path)
			b, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			apimartPayload = b
			_, _ = io.WriteString(w, `{"data":[{"task_id":"task_apimart_nb3_q"}]}`)
		}))
		defer apimartUpstream.Close()

		kieUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.Equal(t, "/api/v1/jobs/createTask", r.URL.Path)
			b, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			kiePayload = b
			_, _ = io.WriteString(w, `{"code":200,"data":{"taskId":"kie_nb3_q_task"}}`)
		}))
		defer kieUpstream.Close()

		apimartProvider := &APIMart{BaseURL: apimartUpstream.URL, Key: "apimart-key", Client: apimartUpstream.Client()}
		id, e := apimartProvider.SubmitTask(context.Background(), &AsyncRequest{
			JobID:      "nb3-apimart-q",
			Model:      "nano-banana-3",
			Prompt:     "茶杯",
			Size:       "16:9",
			Resolution: "4k",
			Quality:    "high",
		})
		require.Nil(t, e)
		assert.Equal(t, "task_apimart_nb3_q", id)
		require.NotEmpty(t, apimartPayload)
		assert.False(t, gjson.GetBytes(apimartPayload, "quality").Exists())

		kieProvider := &Kie{BaseURL: kieUpstream.URL, UploadBaseURL: kieUpstream.URL, Key: "kie-key", Client: kieUpstream.Client()}
		id, e = kieProvider.SubmitTask(context.Background(), &AsyncRequest{
			JobID:      "nb3-kie-q",
			Model:      "nano-banana-3",
			Prompt:     "茶杯",
			Size:       "16:9",
			Resolution: "4k",
			Quality:    "max",
		})
		require.Nil(t, e)
		assert.Equal(t, "kie_nb3_q_task", id)
		require.NotEmpty(t, kiePayload)
		assert.False(t, gjson.GetBytes(kiePayload, "quality").Exists())
		assert.False(t, gjson.GetBytes(kiePayload, "input.quality").Exists())
	})
}

func TestAsyncStoreAPIMartNanoBanana3UsesRatioAndFloorValidation(t *testing.T) {
	run := func(t *testing.T, model string, width, height int) *asyncTask {
		t.Helper()
		picture := asyncPicture(t, width, height)
		routes := map[string]Route{
			"apimart": {
				AsyncProvider: &APIMart{},
				Token:         "key",
				Models: map[string]bool{
					"nano-banana-3":          true,
					"gpt-image-2.6-sunburst": true,
				},
			},
		}
		client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(picture))}, nil
		})}
		manager, err := openAsyncManager(AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 1, MaxPending: 1, TaskTimeoutSeconds: 3600, RetentionHours: 24}, routes, client, time.Millisecond)
		require.NoError(t, err)
		defer manager.Close()

		req := &AsyncRequest{JobID: "apimart-size-test", Model: model, Prompt: "海边日落", Size: "16:9", Resolution: "1k"}
		task, e := manager.create("apimart", req)
		require.Nil(t, e)
		task.Status = "downloading"
		task.ProviderTaskID = "task_accepted"
		task.ResultURLs = []byte(`["https://cdn.example/output.png"]`)
		require.NoError(t, manager.save(task))
		require.NoError(t, manager.runOnce(context.Background()))
		got, err := manager.get("apimart", req.JobID)
		require.NoError(t, err)
		return got
	}

	nb3 := run(t, "nano-banana-3", 1344, 756)
	assert.Equal(t, "succeeded", nb3.Status)
	assert.Equal(t, "1344x756", nb3.ActualSize)
	assert.Empty(t, nb3.ErrorCode)

	gpt26 := run(t, "gpt-image-2.6-sunburst", 1344, 756)
	assert.Equal(t, "failed", gpt26.Status)
	assert.Equal(t, "image_resolution_mismatch", gpt26.ErrorCode)
	assert.False(t, gpt26.Retryable)

	nb3BadRatio := run(t, "nano-banana-3", 1000, 1000)
	assert.Equal(t, "failed", nb3BadRatio.Status)
	assert.Equal(t, "image_resolution_mismatch", nb3BadRatio.ErrorCode)
	assert.False(t, nb3BadRatio.Retryable)
}
