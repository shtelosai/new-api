package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/tidwall/gjson"
)

const (
	openAIImagesTimeout = 170 * time.Second
	// 提交前任务至少还要剩这么久：一次生成的上限，加上查询和落盘的余量。
	openAIImagesSubmitWindow = openAIImagesTimeout + 30*time.Second
	openAIImagesRetention    = 30 * time.Minute
	// 同时留在内存里的成品数。一张 4K 成品连同上游响应要占两百多 MB，其余的先停在上游连接里等。
	openAIImagesHeld = 2
)

var openAIImagesModelPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,47}$`)

// inlineResultProvider 由同步返回图片的上游实现：结果在内存里，不经过下载地址。
type inlineResultProvider interface {
	InlineResult(id string) ([]byte, bool)
	ReleaseInlineResult(id string)
}

type openAIImagesJob struct {
	done      bool
	picture   []byte
	failure   *AsyncError
	startedAt time.Time
}

// OpenAIImages 对接只支持同步返回的 OpenAI 兼容图片接口。
// 上游要等几十秒，SubmitTask 只启动后台请求，避免占住任务循环。
type OpenAIImages struct {
	BaseURL       string
	Key           string
	Client        *http.Client
	MaxConcurrent int

	mu         sync.Mutex
	jobs       map[string]*openAIImagesJob
	generating int
	heldOnce   sync.Once
	held       chan struct{}
}

func (p *OpenAIImages) slots() chan struct{} {
	p.heldOnce.Do(func() { p.held = make(chan struct{}, openAIImagesHeld) })
	return p.held
}

// drop 删掉任务并还回它占的成品位；调用方持有 mu。
func (p *OpenAIImages) drop(id string) {
	if job := p.jobs[id]; job != nil && len(job.picture) > 0 {
		<-p.slots()
	}
	delete(p.jobs, id)
}

func (p *OpenAIImages) concurrency() int {
	if p.MaxConcurrent <= 0 {
		return 10
	}
	return p.MaxConcurrent
}

// active 是占着内存的任务数：正在生成的，加上已出图还没落盘的；没人来取的结果到期清掉，不会一直占名额。
func (p *OpenAIImages) active() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	count := p.generating
	for id, job := range p.jobs {
		if time.Since(job.startedAt) > openAIImagesRetention {
			p.drop(id)
		} else if len(job.picture) > 0 {
			count++
		}
	}
	return count
}

func (p *OpenAIImages) ValidateTask(r *AsyncRequest) *AsyncError {
	if !openAIImagesModelPattern.MatchString(r.Model) {
		return asyncError(400, "invalid_request_error", "图片模型标识无效", false)
	}
	if e := validateAsyncFields(r); e != nil {
		return e
	}
	if _, ok := apimartNativeSize(r.Size, r.Resolution); !ok {
		return asyncError(400, "unsupported_image_options", "本渠道不支持此比例", true)
	}
	return nil
}

func (p *OpenAIImages) SubmitTask(_ context.Context, r *AsyncRequest) (string, *AsyncError) {
	if e := p.ValidateTask(r); e != nil {
		return "", e
	}
	request := *r
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.jobs == nil {
		p.jobs = map[string]*openAIImagesJob{}
	}
	if _, exists := p.jobs[r.JobID]; !exists {
		p.jobs[r.JobID] = &openAIImagesJob{startedAt: time.Now()}
		p.generating++
		go p.run(&request)
	}
	return r.JobID, nil
}

func (p *OpenAIImages) run(r *AsyncRequest) {
	ctx, cancel := context.WithTimeout(context.Background(), openAIImagesTimeout)
	defer cancel()
	picture, failure := p.generate(ctx, r)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.generating--
	if job := p.jobs[r.JobID]; job != nil {
		job.done, job.picture, job.failure = true, picture, failure
	} else if len(picture) > 0 {
		// 任务已先一步结束，图没人要了。
		<-p.slots()
	}
}

// post 在读取成功响应前先占一个成品位；返回 200 且无错时由调用方归还。
func (p *OpenAIImages) post(ctx context.Context, target, contentType string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+p.Key)
	req.Header.Set("Content-Type", contentType)
	resp, err := p.Client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamMessageBodyBytes))
		return resp.StatusCode, data, err
	}
	select {
	case p.slots() <- struct{}{}:
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
	const limit = 96 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err == nil && len(data) > limit {
		err = errors.New("响应超过大小限制")
	}
	if err != nil {
		<-p.slots()
		return 0, nil, err
	}
	return resp.StatusCode, data, nil
}

// generate 成功时返回的图片仍占着一个成品位，由 drop 归还。
func (p *OpenAIImages) generate(ctx context.Context, r *AsyncRequest) ([]byte, *AsyncError) {
	size, _ := apimartNativeSize(r.Size, r.Resolution)
	target, contentType := p.BaseURL+"/images/generations", "application/json"
	var body []byte
	if len(r.ImageURLs) > 0 {
		form, formType, e := openAIImagesEditForm(r, size)
		if e != nil {
			return nil, e
		}
		target, contentType, body = p.BaseURL+"/images/edits", formType, form
		// 参考图已编进表单，原文不必陪着等上游几十秒。
		r.ImageURLs, r.MaskURL = nil, ""
	} else {
		payload := map[string]any{"model": r.Model, "prompt": r.Prompt, "size": size, "n": 1}
		if r.Quality != "" {
			payload["quality"] = r.Quality
		}
		body, _ = common.Marshal(payload)
	}
	status, response, err := p.post(ctx, target, contentType, body)
	// 上游网关偶发 429/5xx 时没有出图，剩余时间够一次生成就原样重试，最多再试两次。
	for retry := 0; retry < 2 && err == nil && openAIImagesRetryable(status); retry++ {
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < 60*time.Second {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
		status, response, err = p.post(ctx, target, contentType, body)
	}
	if err != nil {
		reason := "连接中断或响应超限"
		if ctx.Err() != nil {
			reason = "等待上游超时"
		} else if requestNeverSent(err) {
			reason = requestNeverSentReason(err)
		}
		return nil, &AsyncError{Code: "openai_images_failed", Message: "上游请求失败", UpstreamMessage: reason}
	}
	if status != 200 {
		return nil, &AsyncError{Code: "openai_images_rejected", Message: "上游拒绝任务", UpstreamStatus: status, UpstreamMessage: extractUpstreamMessage(response, p.Key)}
	}
	encoded := gjson.GetBytes(response, "data.0.b64_json").String()
	if encoded == "" {
		<-p.slots()
		// 上游回 200 却没有图，原因只在响应里，留下原话才查得清。
		return nil, &AsyncError{Code: "image_result_invalid", Message: "上游未返回图片", UpstreamStatus: status, UpstreamMessage: extractUpstreamMessage(response, p.Key)}
	}
	picture, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(picture) == 0 {
		<-p.slots()
		return nil, &AsyncError{Code: "image_result_invalid", Message: "上游未返回图片", UpstreamStatus: status, UpstreamMessage: "图片编码损坏"}
	}
	return picture, nil
}

func openAIImagesEditForm(r *AsyncRequest, size string) ([]byte, string, *AsyncError) {
	var buffer bytes.Buffer
	form := multipart.NewWriter(&buffer)
	fields := map[string]string{"model": r.Model, "prompt": r.Prompt, "size": size, "n": "1"}
	if r.Quality != "" {
		fields["quality"] = r.Quality
	}
	for key, value := range fields {
		if form.WriteField(key, value) != nil {
			return nil, "", asyncError(400, "invalid_image_input", "参考图无效", false)
		}
	}
	add := func(field, value string, limit int) *AsyncError {
		data, mime, e := decodeImageInput(value, limit)
		if e != nil {
			return e
		}
		name := "input." + strings.TrimPrefix(mime, "image/")
		part, err := form.CreateFormFile(field, name)
		if err == nil {
			_, err = part.Write(data)
		}
		if err != nil {
			return asyncError(400, "invalid_image_input", "参考图无效", false)
		}
		return nil
	}
	for _, input := range r.ImageURLs {
		if e := add("image[]", input, 20<<20); e != nil {
			return nil, "", e
		}
	}
	if r.MaskURL != "" {
		if e := add("mask", r.MaskURL, 4<<20); e != nil {
			return nil, "", e
		}
	}
	if form.Close() != nil {
		return nil, "", asyncError(400, "invalid_image_input", "参考图无效", false)
	}
	return buffer.Bytes(), form.FormDataContentType(), nil
}

func (p *OpenAIImages) PollTask(_ context.Context, id string) (*TaskResult, *AsyncError) {
	p.mu.Lock()
	defer p.mu.Unlock()
	job := p.jobs[id]
	if job == nil {
		// 进程重启后结果已丢，按失败退款，不重新生成。
		return nil, &AsyncError{Code: "openai_images_lost", Message: "图片结果已丢失"}
	}
	if !job.done {
		return &TaskResult{Pending: true}, nil
	}
	if job.failure != nil {
		return nil, job.failure
	}
	return &TaskResult{Inline: true}, nil
}

func (p *OpenAIImages) InlineResult(id string) ([]byte, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	job := p.jobs[id]
	if job == nil || len(job.picture) == 0 {
		return nil, false
	}
	return job.picture, true
}

// ReleaseInlineResult 在任务结束后调用，不论成败；图片留到过期会占满内存和生成名额。
func (p *OpenAIImages) ReleaseInlineResult(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.drop(id)
}

func openAIImagesRetryable(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout || status == http.StatusInternalServerError
}
