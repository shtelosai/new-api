package service

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/google/uuid"
)

type imageAdapterStatus struct {
	ID              string `json:"id"`
	Status          string `json:"status"`
	ErrorCode       string `json:"error_code"`
	Retryable       bool   `json:"retryable"`
	UpstreamStatus  int    `json:"upstream_status"`
	UpstreamMessage string `json:"upstream_message"`
	ActualSize      string `json:"actual_size"`
	OutputFormat    string `json:"output_format"`
	ImageCount      int    `json:"image_count"`
	ProviderTaskID  string `json:"provider_task_id"`
	ResultExpired   bool   `json:"result_expired"`
}

const (
	// 单步可能因适配服务卡住占用近三分钟，几个 worker 并发领取（租约防重）让其他任务照常推进。
	// 每步可能持有数十 MB 的请求与结果，网关和适配服务内存都随并发增长，数量不宜再大。
	imageJobWorkers = 4
	// 失败或结果未知的任务隔这么多个轮询周期再追问，故障时不让积压任务反复压向适配服务。
	imageJobSlowPollRounds = 10
	// 创建满三天仍结果未知就自动退款；满 24 小时起进入人工核查，中间留两天查上游账单。
	imageJobAutoRefundAfterSeconds = 3 * model.ImageJobReviewAfterSeconds
)

// Run 持续推进任务直到 ctx 结束。维护动作单独成环，不受任务步骤卡住或报错影响。
func (s *ImageJobService) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { s.maintainLoop(ctx) })
	for range imageJobWorkers {
		wg.Go(func() { s.work(ctx) })
	}
	wg.Wait()
}

func (s *ImageJobService) work(ctx context.Context) {
	ticker := time.NewTicker(s.PollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		claimed, err := s.step(ctx)
		if err != nil && ctx.Err() == nil {
			common.SysError("异步图片任务推进暂时失败，等待持久任务恢复: " + err.Error())
		}
		// 领到过任务就接着领下一个到期的；推进过的任务已排到之后的周期，不会原地空转。
		if claimed {
			continue
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

func (s *ImageJobService) maintainLoop(ctx context.Context) {
	ticker := time.NewTicker(s.PollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := s.maintain(ctx); err != nil && ctx.Err() == nil {
			common.SysError("异步图片维护动作暂时失败: " + err.Error())
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

// RunOnce 同步执行一步任务推进和一轮维护。
func (s *ImageJobService) RunOnce(ctx context.Context) error {
	_, stepErr := s.step(ctx)
	return errors.Join(stepErr, s.maintain(ctx))
}

// 即使暂无图片任务，仍恢复暂态失败的额度移交；各项独立执行，一项失败不跳过其他项。
func (s *ImageJobService) maintain(ctx context.Context) error {
	return errors.Join(model.ReconcileImageJobAccounting(ctx), model.ProjectImageJobLogs(ctx), s.cleanup(ctx))
}

// step 领取一个到期任务并推进一步；claimed 为 false 表示没有领到任务。
func (s *ImageJobService) step(ctx context.Context) (claimed bool, err error) {
	if !model.ImageJobAccountingSupported() {
		return false, errors.New("异步图片金额同步暂不可用")
	}
	job, err := model.ClaimImageJob(ctx, uuid.NewString(), time.Now().Unix(), s.LeaseSeconds)
	if err != nil || job == nil {
		return false, err
	}
	workCtx, cancel := context.WithTimeout(ctx, time.Duration(s.LeaseSeconds-10)*time.Second)
	defer cancel()
	err = s.advance(workCtx, job)
	delay := s.PollInterval
	if err != nil || job.Status == "unknown" {
		delay *= imageJobSlowPollRounds
	}
	_ = model.UpdateImageJobLease(ctx, job, map[string]any{"lease_owner": "", "lease_until": 0, "next_poll_at": time.Now().Add(delay).Unix()})
	if err != nil {
		return true, fmt.Errorf("任务 %s: %w", job.ID, err)
	}
	return true, nil
}

func (s *ImageJobService) advance(ctx context.Context, job *model.ImageJob) error {
	if job.Status == "settling" {
		picture, err := os.ReadFile(filepath.Join(s.DataDir, "results", job.ID))
		if err != nil || len(picture) > 64<<20 || int64(len(picture)) != job.Bytes || fmt.Sprintf("%x", sha256.Sum256(picture)) != job.ResultHash {
			return errors.New("图片结果尚未恢复，暂不结算")
		}
		return model.SettleImageJob(ctx, job.ID, true, "", job.LeaseOwner)
	}
	payload, err := os.ReadFile(filepath.Join(s.DataDir, "requests", job.ID))
	if err != nil {
		return err
	}
	var request model.ImageJobRequest
	if len(payload) > 64<<20 || common.Unmarshal(payload, &request) != nil {
		return errors.New("图片持久请求损坏")
	}
	digest, err := request.Hash()
	if err != nil || digest != job.RequestHash {
		return errors.New("图片持久请求校验失败")
	}
	var channel *model.Channel
	if job.Status == "queued" {
		channels, err := model.ImageJobChannels(ctx, job.TokenID, request)
		if err != nil {
			if errors.Is(err, model.ErrImageJobAuth) || errors.Is(err, model.ErrTworkRouteDenied) {
				return model.SettleImageJob(ctx, job.ID, false, "image_auth_revoked", job.LeaseOwner)
			}
			return err
		}
		var attempted []int
		if common.UnmarshalJsonStr(job.AttemptedChannels, &attempted) != nil {
			return errors.New("图片渠道尝试记录损坏")
		}
		for _, candidate := range channels {
			tried := false
			for _, id := range attempted {
				if id == candidate.Id {
					tried = true
					break
				}
			}
			if !tried {
				channel = candidate
				break
			}
		}
		if channel == nil {
			return model.SettleImageJob(ctx, job.ID, false, "image_no_channel", job.LeaseOwner)
		}
		provider, family := model.ImageModelProvider, ""
		if request.Model == "" {
			if provider, family, err = channel.ImageJobProvider(); err != nil {
				return err
			}
		}
		attempted = append(attempted, channel.Id)
		encoded, _ := common.Marshal(attempted)
		if err = model.UpdateImageJobLease(ctx, job, map[string]any{"status": "submitting", "channel_id": channel.Id, "adapter_base_url": *channel.BaseURL, "image_provider": provider, "model_family": family, "attempted_channels": string(encoded)}); err != nil {
			return err
		}
		job.ChannelID = channel.Id
		job.AdapterBaseURL = *channel.BaseURL
		job.ImageProvider = provider
		job.ModelFamily = family
		job.AttemptedChannels = string(encoded)
		return s.submit(ctx, job, request, channel)
	}
	channel, err = model.GetChannelById(job.ChannelID, true)
	if err != nil {
		return err
	}
	// 已受理任务始终查原 adapter + job_id；渠道撤权只阻止下一次提交，不把已受理任务转投备用。
	response, status, err := s.adapterRequest(ctx, channel, imageJobEndpoint(job, channel)+"/"+job.ID, "GET", nil, 64<<10)
	if err != nil {
		return err
	}
	// 只在适配服务当场确认拿不出图时退款；连不上时不会走到这里，图可能已经生成好只是看不到。
	if job.Status == "unknown" && time.Now().Unix()-job.CreatedAt >= imageJobAutoRefundAfterSeconds && imageJobAdapterHasNoResult(status, response, job.ID) && common.GetEnvOrDefaultBool("TWORK_IMAGE_TASKS_AUTO_REFUND_ENABLED", true) {
		settled, err := model.RefundImageJob(ctx, job.ID, model.ImageJobErrorUnknownExpired, job.LeaseOwner)
		if err == nil && settled != nil {
			common.SysLog(fmt.Sprintf("异步图片任务超时仍结果未知，已自动退款: job=%s user=%d quota=%d", settled.ID, settled.UserID, settled.ReservedQuota))
		}
		return err
	}
	if status == 404 && (job.Status == "submitting" || job.Status == "unknown") && job.ProviderTaskID == "" {
		// adapter 对 route+job_id 持久幂等；网络中断只重放同一接收标识，禁止新 ID/换渠道。
		authorized, err := model.ImageJobChannels(ctx, job.TokenID, request)
		if err != nil {
			return err
		}
		for _, candidate := range authorized {
			if candidate.Id == channel.Id && candidate.BaseURL != nil && *candidate.BaseURL == job.AdapterBaseURL {
				return s.submit(ctx, job, request, channel)
			}
		}
		return model.UpdateImageJobLease(ctx, job, map[string]any{"status": "unknown", "error_code": "image_auth_revoked"})
	}
	if status != 200 {
		return errors.New("图片任务查询暂不可用")
	}
	var result imageAdapterStatus
	if common.Unmarshal(response, &result) != nil || result.ID != job.ID {
		return errors.New("图片任务响应身份不一致")
	}
	return s.applyStatus(ctx, job, request, channel, result)
}

// imageJobAdapterHasNoResult 只认适配服务对这个任务的明确回应：仍是 unknown，或查无此任务。
// 路由配错等其他 404 不算。
func imageJobAdapterHasNoResult(status int, body []byte, id string) bool {
	switch status {
	case 200:
		var result imageAdapterStatus
		return common.Unmarshal(body, &result) == nil && result.ID == id && result.Status == "unknown"
	case 404:
		var problem struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		return common.Unmarshal(body, &problem) == nil && problem.Error.Code == "image_task_not_found"
	}
	return false
}

func (s *ImageJobService) submit(ctx context.Context, job *model.ImageJob, r model.ImageJobRequest, ch *model.Channel) error {
	upstreamModel := ch.ImageJobUpstreamModel(job.ModelFamily)
	if r.Model != "" {
		upstreamModel = r.Model
	}
	body := map[string]any{"job_id": job.ID, "model": upstreamModel, "prompt": r.Prompt, "size": r.Size, "resolution": r.Resolution, "background": r.Background}
	if r.OutputFormat != "" {
		body["output_format"] = r.OutputFormat
	}
	if r.OutputCompression != nil {
		body["output_compression"] = *r.OutputCompression
	}
	quality := r.Quality
	if r.Model == "" {
		version, err := ch.ImageJobVersion()
		if err != nil {
			return err
		}
		quality = r.ChatQuality(version)
	}
	if quality != "" {
		body["quality"] = quality
	}
	if len(r.ImageURLs) > 0 {
		body["image_urls"] = r.ImageURLs
	}
	if r.MaskURL != "" {
		body["mask_url"] = r.MaskURL
	}
	encoded, err := common.Marshal(body)
	if err != nil {
		return err
	}
	response, status, err := s.adapterRequest(ctx, ch, imageJobEndpoint(job, ch), "POST", encoded, 64<<10)
	if err != nil {
		return model.UpdateImageJobLease(ctx, job, map[string]any{"status": "unknown", "error_code": "image_submission_unknown"})
	}
	if status == 202 || status == 200 {
		var result imageAdapterStatus
		if common.Unmarshal(response, &result) != nil || result.ID != job.ID {
			return model.UpdateImageJobLease(ctx, job, map[string]any{"status": "unknown", "error_code": "image_submission_unknown"})
		}
		return s.applyStatus(ctx, job, r, ch, result)
	}
	var problem struct {
		Error struct {
			Code            string `json:"code"`
			Retryable       bool   `json:"retryable"`
			UpstreamStatus  int    `json:"upstream_status"`
			UpstreamMessage string `json:"upstream_message"`
		} `json:"error"`
	}
	if common.Unmarshal(response, &problem) == nil && problem.Error.Retryable && imageJobDefinitelyNotAccepted(problem.Error.Code) {
		return requeueRejectedImageJob(ctx, job, problem.Error.Code, problem.Error.UpstreamStatus, problem.Error.UpstreamMessage)
	}
	// 非 2xx 不等价于未受理。只将明确的校验/认证拒绝结为失败，模糊响应保持 unknown。
	if status == 400 || status == 401 || status == 403 || status == 422 {
		return model.SettleImageJob(ctx, job.ID, false, "image_request_invalid", job.LeaseOwner)
	}
	return model.UpdateImageJobLease(ctx, job, map[string]any{"status": "unknown", "error_code": "image_submission_unknown"})
}

func imageJobDefinitelyNotAccepted(code string) bool {
	switch code {
	case "sub2api_ratio_mismatch", "sub2api_submit_rejected", "sub2api_hourly_limit", "apimart_submit_rejected", "kie_submit_rejected", "image_input_unavailable", "image_upload_failed", "unsupported_image_options":
		return true
	}
	return false
}

// requeueRejectedImageJob 记录本渠道拒单原话并将任务打回排队，供下次换渠道重试。
func requeueRejectedImageJob(ctx context.Context, job *model.ImageJob, errorCode string, upstreamStatus int, upstreamMessage string) error {
	var rejects []model.ImageJobChannelReject
	if job.ChannelRejects != "" && common.UnmarshalJsonStr(job.ChannelRejects, &rejects) != nil {
		rejects = nil
	}
	if runes := []rune(upstreamMessage); len(runes) > 300 {
		upstreamMessage = string(runes[:299]) + "…"
	}
	rejects = append(rejects, model.ImageJobChannelReject{
		ChannelID:       job.ChannelID,
		ErrorCode:       errorCode,
		UpstreamStatus:  upstreamStatus,
		UpstreamMessage: upstreamMessage,
		At:              time.Now().Unix(),
	})
	encoded, err := common.Marshal(rejects)
	if err != nil {
		return err
	}
	fields := map[string]any{
		"status":           "queued",
		"error_code":       "",
		"provider_task_id": "",
		"channel_rejects":  string(encoded),
	}
	if err := model.UpdateImageJobLease(ctx, job, fields); err != nil {
		return err
	}
	job.ChannelRejects = string(encoded)
	return nil
}

func (s *ImageJobService) applyStatus(ctx context.Context, job *model.ImageJob, r model.ImageJobRequest, ch *model.Channel, result imageAdapterStatus) error {
	if result.ResultExpired {
		// 过期不是上游失败证明；旧适配器也可能对受理未知任务返回过期标记。
		if result.Status == "unknown" {
			return model.UpdateImageJobLease(ctx, job, map[string]any{"status": "unknown", "error_code": "image_submission_unknown"})
		}
		return model.SettleImageJob(ctx, job.ID, false, "image_result_expired", job.LeaseOwner)
	}
	switch result.Status {
	case "failed", "canceled":
		if result.Retryable && result.ProviderTaskID == "" && job.ProviderTaskID == "" && imageJobDefinitelyNotAccepted(result.ErrorCode) {
			return requeueRejectedImageJob(ctx, job, result.ErrorCode, result.UpstreamStatus, result.UpstreamMessage)
		}
		return model.SettleImageJob(ctx, job.ID, false, imageJobSafeError(result.ErrorCode), job.LeaseOwner)
	case "queued", "submitting", "running", "unknown", "downloading":
		status := "running"
		if result.Status == "unknown" {
			status = "unknown"
		}
		return model.UpdateImageJobLease(ctx, job, map[string]any{"status": status, "provider_task_id": result.ProviderTaskID, "error_code": ""})
	case "succeeded":
		if result.ImageCount != 1 {
			return model.SettleImageJob(ctx, job.ID, false, "image_result_invalid", job.LeaseOwner)
		}
		if err := model.UpdateImageJobLease(ctx, job, map[string]any{"status": "downloading", "provider_task_id": result.ProviderTaskID}); err != nil {
			return err
		}
		picture, status, err := s.adapterRequest(ctx, ch, imageJobEndpoint(job, ch)+"/"+job.ID+"/result", "GET", nil, 64<<20)
		if err != nil || status != 200 {
			return errors.New("图片结果暂不可下载")
		}
		provider := job.ImageProvider
		if provider != "kie" && provider != "apimart" && provider != "sub2api" && provider != "supergpt" && provider != model.ImageModelProvider {
			return errors.New("图片原始提供方记录无效")
		}
		version, _ := ch.ImageJobVersion()
		actual, format, err := ValidateImageJobResult(picture, r, provider, version)
		if err != nil {
			return model.SettleImageJob(ctx, job.ID, false, imageJobSafeError(err.Error()), job.LeaseOwner)
		}
		if (result.ActualSize != "" && result.ActualSize != actual) || (result.OutputFormat != "" && result.OutputFormat != format) {
			return model.SettleImageJob(ctx, job.ID, false, "image_result_invalid", job.LeaseOwner)
		}
		if err = s.writeImmutable("results", job.ID, picture); err != nil {
			return err
		}
		fields := map[string]any{"status": "settling", "actual_size": actual, "output_format": format, "bytes": len(picture), "result_hash": fmt.Sprintf("%x", sha256.Sum256(picture)), "error_code": ""}
		if err = model.UpdateImageJobLease(ctx, job, fields); err != nil {
			return err
		}
		return model.SettleImageJob(ctx, job.ID, true, "", job.LeaseOwner)
	default:
		return errors.New("图片任务状态无效")
	}
}
