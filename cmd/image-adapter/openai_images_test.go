package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openAIImagesServer(t *testing.T, picture []byte, delay time.Duration, status int) (*OpenAIImages, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(delay)
		if status != 200 {
			w.WriteHeader(status)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": base64.StdEncoding.EncodeToString(picture)}}})
	}))
	t.Cleanup(server.Close)
	return &OpenAIImages{BaseURL: server.URL + "/v1", Key: "k", Client: server.Client()}, &calls
}

func openAIImagesRequest() *AsyncRequest {
	return &AsyncRequest{JobID: "job-1", Model: "gpt-image-2.6-flare", Prompt: "杯子", Size: "16:9", Resolution: "1k"}
}

func waitOpenAIImages(t *testing.T, p *OpenAIImages) (*TaskResult, *AsyncError) {
	t.Helper()
	var result *TaskResult
	var failure *AsyncError
	require.Eventually(t, func() bool {
		result, failure = p.PollTask(context.Background(), "job-1")
		return failure != nil || !result.Pending
	}, 2*time.Second, 5*time.Millisecond)
	return result, failure
}

func TestOpenAIImagesSubmitDoesNotBlockTaskLoop(t *testing.T) {
	p, _ := openAIImagesServer(t, asyncPicture(t, 64, 64), 300*time.Millisecond, 200)
	started := time.Now()
	id, e := p.SubmitTask(context.Background(), openAIImagesRequest())
	require.Nil(t, e)
	assert.Less(t, time.Since(started), 100*time.Millisecond)
	result, failure := p.PollTask(context.Background(), id)
	require.Nil(t, failure)
	assert.True(t, result.Pending)
}

func TestOpenAIImagesReturnsInlinePictureOnce(t *testing.T) {
	picture := asyncPicture(t, 64, 64)
	p, calls := openAIImagesServer(t, picture, 0, 200)
	_, e := p.SubmitTask(context.Background(), openAIImagesRequest())
	require.Nil(t, e)
	_, e = p.SubmitTask(context.Background(), openAIImagesRequest())
	require.Nil(t, e)
	result, failure := waitOpenAIImages(t, p)
	require.Nil(t, failure)
	assert.True(t, result.Inline)
	data, ok := p.InlineResult("job-1")
	require.True(t, ok)
	assert.Equal(t, picture, data)
	assert.Equal(t, int32(1), calls.Load(), "重复提交不能重复扣上游费用")
}

func TestOpenAIImagesFailureIsTerminal(t *testing.T) {
	p, _ := openAIImagesServer(t, nil, 0, 400)
	_, e := p.SubmitTask(context.Background(), openAIImagesRequest())
	require.Nil(t, e)
	_, failure := waitOpenAIImages(t, p)
	require.NotNil(t, failure)
	assert.Equal(t, "openai_images_rejected", failure.Code)
}

func TestOpenAIImagesLostResultFailsInsteadOfRegenerating(t *testing.T) {
	p, calls := openAIImagesServer(t, nil, 0, 200)
	_, failure := p.PollTask(context.Background(), "gone")
	require.NotNil(t, failure)
	assert.Equal(t, "openai_images_lost", failure.Code)
	assert.Zero(t, calls.Load())
}

func TestOpenAIImagesRejectsUnsafeModelAndKeepsLegacyModelCheck(t *testing.T) {
	r := openAIImagesRequest()
	r.Model = "../other"
	assert.NotNil(t, (&OpenAIImages{}).ValidateTask(r))
	legacy := openAIImagesRequest()
	assert.Nil(t, validateAsyncRequest(legacy), "对话生图异步入口接受 GPT Image 2.6")
	legacy.Model = "gpt-image-2.5-flare"
	assert.Nil(t, validateAsyncRequest(legacy))
	legacy.Model = "gemini-3-pro-image"
	assert.NotNil(t, validateAsyncRequest(legacy), "异步入口只接受 GPT Image 2.5/2.6 家族")
}

func TestOpenAIImagesRetriesTransientUpstreamFailure(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": base64.StdEncoding.EncodeToString([]byte("png"))}}})
	}))
	t.Cleanup(server.Close)
	p := &OpenAIImages{BaseURL: server.URL + "/v1", Key: "k", Client: server.Client()}
	_, e := p.SubmitTask(context.Background(), openAIImagesRequest())
	require.Nil(t, e)
	require.Eventually(t, func() bool {
		result, failure := p.PollTask(context.Background(), "job-1")
		return failure == nil && !result.Pending
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(2), calls.Load())
}

func TestOpenAIImagesDoesNotRetryRejection(t *testing.T) {
	p, calls := openAIImagesServer(t, nil, 0, 400)
	_, e := p.SubmitTask(context.Background(), openAIImagesRequest())
	require.Nil(t, e)
	_, failure := waitOpenAIImages(t, p)
	require.NotNil(t, failure)
	assert.Equal(t, int32(1), calls.Load())
}

func TestOpenAIImagesCompletesThroughAsyncManager(t *testing.T) {
	picture := asyncPicture(t, 1024, 1024)
	provider, calls := openAIImagesServer(t, picture, 0, 200)
	routes := map[string]Route{"supergpt": {AsyncProvider: provider, Token: "route-key", Models: map[string]bool{"gpt-image-2.6-flare": true}}}
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 2, MaxPending: 20, TaskTimeoutSeconds: 3600, RetentionHours: 24}
	manager, err := openAsyncManager(config, routes, provider.Client, time.Millisecond)
	require.NoError(t, err)
	_, e := manager.create("supergpt", openAIImagesRequest())
	require.Nil(t, e)
	var task *asyncTask
	require.Eventually(t, func() bool {
		require.NoError(t, manager.runOnce(context.Background()))
		task, err = manager.get("supergpt", "job-1")
		require.NoError(t, err)
		return task.Status == "succeeded" || task.Status == "failed"
	}, 3*time.Second, 5*time.Millisecond)
	assert.Equal(t, "succeeded", task.Status, task.ErrorCode)
	assert.Equal(t, "1024x1024", task.ActualSize)
	assert.Equal(t, 1, task.ImageCount)
	assert.Equal(t, int32(1), calls.Load())
	_, held := provider.InlineResult("job-1")
	assert.False(t, held, "图片已落盘，不再占内存")
	stored, err := os.ReadFile(filepath.Join(config.DataDir, "results", task.Key))
	require.NoError(t, err)
	assert.Equal(t, picture, stored)
}

func openAIImagesManager(t *testing.T, provider *OpenAIImages) *AsyncManager {
	t.Helper()
	routes := map[string]Route{"supergpt": {AsyncProvider: provider, Token: "route-key", Models: map[string]bool{"gpt-image-2.6-flare": true}}}
	config := AsyncConfig{Enabled: true, DataDir: filepath.Join(t.TempDir(), "tasks"), Workers: 8, MaxPending: 20, TaskTimeoutSeconds: 900, RetentionHours: 24}
	manager, err := openAsyncManager(config, routes, provider.Client, time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = manager.Close() })
	return manager
}

func openAIImagesStatuses(t *testing.T, manager *AsyncManager) map[string]int {
	t.Helper()
	var tasks []asyncTask
	require.NoError(t, manager.db.Omit("payload").Find(&tasks).Error)
	counts := map[string]int{}
	for _, task := range tasks {
		counts[task.Status]++
	}
	return counts
}

// 超出上限的任务要留在队列里等，不能一起向上游要图：每张都占着参考图和成品的内存。
func TestOpenAIImagesQueuesBeyondConcurrencyLimit(t *testing.T) {
	picture := asyncPicture(t, 1024, 1024)
	var current, peak, calls atomic.Int32
	release := make(chan struct{})
	open := sync.OnceFunc(func() { close(release) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if now := current.Add(1); now > peak.Load() {
			peak.Store(now)
		}
		defer current.Add(-1)
		<-release
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": base64.StdEncoding.EncodeToString(picture)}}})
	}))
	t.Cleanup(func() { open(); server.Close() })
	provider := &OpenAIImages{BaseURL: server.URL + "/v1", Key: "k", Client: server.Client(), MaxConcurrent: 2}
	manager := openAIImagesManager(t, provider)
	for i := range 5 {
		request := openAIImagesRequest()
		request.JobID = fmt.Sprintf("job-%d", i)
		_, e := manager.create("supergpt", request)
		require.Nil(t, e)
	}
	for range 4 {
		require.NoError(t, manager.runOnce(context.Background()))
	}
	require.Eventually(t, func() bool { return calls.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	assert.Equal(t, map[string]int{"running": 2, "queued": 3}, openAIImagesStatuses(t, manager))
	open()
	require.Eventually(t, func() bool {
		require.NoError(t, manager.runOnce(context.Background()))
		return openAIImagesStatuses(t, manager)["succeeded"] == 5
	}, 5*time.Second, 5*time.Millisecond, "名额空出来后排队的任务要接着做完")
	assert.Equal(t, int32(5), calls.Load())
	assert.LessOrEqual(t, peak.Load(), int32(2))
	assert.Zero(t, provider.active())
}

// 已出图、还没落盘的也占内存，同样要算进上限。
func TestOpenAIImagesFinishedPictureHoldsSlotUntilStored(t *testing.T) {
	provider, _ := openAIImagesServer(t, asyncPicture(t, 1024, 1024), 0, 200)
	_, e := provider.SubmitTask(context.Background(), openAIImagesRequest())
	require.Nil(t, e)
	waitOpenAIImages(t, provider)
	assert.Equal(t, 1, provider.active())
	provider.jobs["job-1"].startedAt = time.Now().Add(-openAIImagesRetention - time.Second)
	assert.Zero(t, provider.active(), "没人来取的结果到期要让出名额")
}

// 图片没通过校验时任务已失败，图片不能再留半小时，否则几张坏图就占满内存和名额。
func TestOpenAIImagesReleasesRejectedPicture(t *testing.T) {
	provider, _ := openAIImagesServer(t, []byte("not an image"), 0, 200)
	manager := openAIImagesManager(t, provider)
	_, e := manager.create("supergpt", openAIImagesRequest())
	require.Nil(t, e)
	require.Eventually(t, func() bool {
		require.NoError(t, manager.runOnce(context.Background()))
		return openAIImagesStatuses(t, manager)["failed"] == 1
	}, 3*time.Second, 5*time.Millisecond)
	assert.Zero(t, provider.active())
	_, held := provider.InlineResult("job-1")
	assert.False(t, held)
}

// 排队太久的任务剩余时间不够出图，直接按超时失败，不再花上游的钱。
func TestOpenAIImagesDoesNotSubmitTaskThatCannotFinishInTime(t *testing.T) {
	provider, calls := openAIImagesServer(t, asyncPicture(t, 1024, 1024), 0, 200)
	manager := openAIImagesManager(t, provider)
	task, e := manager.create("supergpt", openAIImagesRequest())
	require.Nil(t, e)
	require.NoError(t, manager.db.Model(&asyncTask{}).Where("key = ?", task.Key).Update("deadline_at", time.Now().Add(openAIImagesTimeout).Unix()).Error)
	require.NoError(t, manager.runOnce(context.Background()))
	task, err := manager.get("supergpt", "job-1")
	require.NoError(t, err)
	assert.Equal(t, "failed", task.Status)
	assert.Equal(t, "image_task_timeout", task.ErrorCode)
	assert.Zero(t, calls.Load())
}

// 参考图编进表单后就放掉原文，等上游的几十秒里不占两份。
func TestOpenAIImagesDropsReferencesOnceEncoded(t *testing.T) {
	picture := asyncPicture(t, 64, 64)
	var fields atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ParseMultipartForm(1<<20) == nil {
			fields.Store(int32(len(r.MultipartForm.File["image[]"])))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": base64.StdEncoding.EncodeToString(picture)}}})
	}))
	t.Cleanup(server.Close)
	p := &OpenAIImages{BaseURL: server.URL + "/v1", Key: "k", Client: server.Client()}
	request := openAIImagesRequest()
	request.ImageURLs = []string{"data:image/png;base64," + base64.StdEncoding.EncodeToString(picture)}
	_, failure := p.generate(context.Background(), request)
	require.Nil(t, failure)
	assert.Equal(t, int32(1), fields.Load())
	assert.Empty(t, request.ImageURLs)
}

// 上游回 200 却没给图时，要留下它的原话，否则事后查不出原因。
func TestOpenAIImagesRecordsWhyNoPictureCameBack(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"created":1,"data":[],"error":{"message":"内容未通过审核"}}`))
	}))
	t.Cleanup(server.Close)
	p := &OpenAIImages{BaseURL: server.URL + "/v1", Key: "k", Client: server.Client()}
	manager := openAIImagesManager(t, p)
	_, e := manager.create("supergpt", openAIImagesRequest())
	require.Nil(t, e)
	require.Eventually(t, func() bool {
		require.NoError(t, manager.runOnce(context.Background()))
		return openAIImagesStatuses(t, manager)["failed"] == 1
	}, 3*time.Second, 5*time.Millisecond)
	task, err := manager.get("supergpt", "job-1")
	require.NoError(t, err)
	assert.Equal(t, "image_result_invalid", task.ErrorCode)
	assert.Equal(t, 200, task.UpstreamStatus)
	assert.Equal(t, "内容未通过审核", task.UpstreamMessage)
}

func TestOpenAIImagesRecordsConnectionFailure(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	server.Close()
	p := &OpenAIImages{BaseURL: server.URL + "/v1", Key: "k", Client: &http.Client{}}
	_, failure := p.generate(context.Background(), openAIImagesRequest())
	require.NotNil(t, failure)
	assert.Equal(t, "openai_images_failed", failure.Code)
	assert.Equal(t, "连接被拒绝", failure.UpstreamMessage)
}

// 成品没落盘前最多留两张在内存，其余的停在上游连接里等，腾出一张才读下一张。
func TestOpenAIImagesKeepsFewPicturesInMemory(t *testing.T) {
	provider, calls := openAIImagesServer(t, asyncPicture(t, 64, 64), 0, 200)
	const total = 5
	for i := range total {
		request := openAIImagesRequest()
		request.JobID = fmt.Sprintf("job-%d", i)
		_, e := provider.SubmitTask(context.Background(), request)
		require.Nil(t, e)
	}
	ready := func() (ids []string) {
		for i := range total {
			id := fmt.Sprintf("job-%d", i)
			if _, ok := provider.InlineResult(id); ok {
				ids = append(ids, id)
			}
		}
		return ids
	}
	require.Eventually(t, func() bool { return calls.Load() == total && len(ready()) == openAIImagesHeld }, 3*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.Len(t, ready(), openAIImagesHeld)
	assert.Equal(t, total, provider.active(), "等着交图的也算占名额")
	stored := 0
	require.Eventually(t, func() bool {
		for _, id := range ready() {
			provider.ReleaseInlineResult(id)
			stored++
		}
		return stored == total
	}, 3*time.Second, 5*time.Millisecond)
	assert.Empty(t, provider.slots())
}

// 任务先一步结束、上游之后才交图：没人来取的图不能一直占着成品位。
func TestOpenAIImagesReturnsSlotWhenTaskEndedFirst(t *testing.T) {
	provider, _ := openAIImagesServer(t, asyncPicture(t, 64, 64), 50*time.Millisecond, 200)
	_, e := provider.SubmitTask(context.Background(), openAIImagesRequest())
	require.Nil(t, e)
	provider.ReleaseInlineResult("job-1")
	assert.Equal(t, 1, provider.active(), "上游还没回来，内存还占着")
	require.Eventually(t, func() bool { return provider.active() == 0 }, 3*time.Second, 5*time.Millisecond)
	assert.Empty(t, provider.slots())
}

// 上游没给图的各种情况都要还回成品位，否则几次失败后再也读不到新图。
func TestOpenAIImagesFailuresReturnSlots(t *testing.T) {
	for _, body := range []string{`{}`, `{"data":[{"b64_json":"!!!"}]}`, `{"data":[{"b64_json":"\n"}]}`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
		p := &OpenAIImages{BaseURL: server.URL + "/v1", Key: "k", Client: server.Client()}
		_, failure := p.generate(context.Background(), openAIImagesRequest())
		require.NotNil(t, failure, body)
		assert.Equal(t, "image_result_invalid", failure.Code)
		assert.Empty(t, p.slots(), body)
		server.Close()
	}
}

// 解析入库要占请求体好几倍的内存，前一个没弄完，后一个得等着。
func TestAsyncCreateHandlesOneRequestBodyAtATime(t *testing.T) {
	provider, _ := openAIImagesServer(t, asyncPicture(t, 64, 64), 0, 200)
	manager := openAIImagesManager(t, provider)
	server := &Server{Async: manager, Routes: manager.routes}
	manager.intake.Lock()
	done := make(chan int, 1)
	go func() {
		r := httptest.NewRequest("POST", "/supergpt/v1/image-tasks", strings.NewReader(`{"job_id":"job-1","model":"gpt-image-2.6-flare","prompt":"杯子","size":"16:9","resolution":"1k"}`))
		r.Header.Set("Authorization", "Bearer route-key")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		done <- w.Code
	}()
	time.Sleep(100 * time.Millisecond)
	assert.Empty(t, openAIImagesStatuses(t, manager))
	manager.intake.Unlock()
	assert.Equal(t, http.StatusAccepted, <-done)
	assert.Equal(t, map[string]int{"queued": 1}, openAIImagesStatuses(t, manager))
}

func TestConfiguredOpenAIImagesConcurrency(t *testing.T) {
	t.Setenv("CANVAS_TEST_KEY", "supplier-key")
	t.Setenv("CANVAS_TEST_TOKEN", strings.Repeat("k", 32))
	configure := func(limit int) (*Server, error) {
		return configuredServer(Config{Listen: "127.0.0.1:8322", TimeoutSeconds: 270, PollIntervalMS: 100, MaxInFlight: 1, Providers: map[string]ProviderConfig{"supergpt": {Adapter: "openai_images", BaseURL: "https://api.example.com/v1", APIKeyEnv: "CANVAS_TEST_KEY", AuthTokenEnv: "CANVAS_TEST_TOKEN", Models: []string{"gpt-image-2.6-flare"}, AsyncEnabled: true, MaxConcurrent: limit}}})
	}
	for limit, want := range map[int]int{0: 10, 3: 3} {
		server, err := configure(limit)
		require.NoError(t, err)
		assert.Equal(t, want, server.Routes["supergpt"].AsyncProvider.(*OpenAIImages).concurrency())
	}
	for _, limit := range []int{-1, 33} {
		_, err := configure(limit)
		assert.Error(t, err)
	}
}
