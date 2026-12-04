package model

import (
	"context"
	"errors"

	"gorm.io/gorm"
)

const (
	// ImageJobReviewAfterSeconds 与适配服务的 24 小时任务超时一致：超过后任务进入人工核查。
	ImageJobReviewAfterSeconds = 24 * 3600

	ImageJobErrorManualRefund   = "image_manual_refund"
	ImageJobErrorUnknownExpired = "image_unknown_expired"
)

var (
	ErrImageJobTooRecent = errors.New("图片任务创建未满 24 小时，不能人工退款")
	ErrImageJobSettled   = errors.New("图片任务已经结束，无需退款")
)

// ImageJobReview 是人工核查用的任务信息，不含提示词、图片和渠道凭据。
type ImageJobReview struct {
	ID             string `json:"id"`
	UserID         int    `json:"user_id"`
	TokenID        int    `json:"token_id"`
	Status         string `json:"status"`
	ErrorCode      string `json:"error_code"`
	ChannelID      int    `json:"channel_id"`
	ImageProvider  string `json:"image_provider"`
	Model          string `json:"model"`
	Resolution     string `json:"resolution"`
	ProviderTaskID string `json:"provider_task_id"`
	ReservedQuota  int    `json:"reserved_quota"`
	PriceCents     int    `json:"price_cents"`
	CreatedAt      int64  `json:"created_at"`
	UpdatedAt      int64  `json:"updated_at"`
}

// ListStuckImageJobs 按创建时间从早到晚返回超过核查时限仍未结束的任务，以及全部此类任务的数量和预扣合计。
func ListStuckImageJobs(ctx context.Context, now int64, offset, limit int) (items []ImageJobReview, total, reservedQuota int64, err error) {
	stuck := func() *gorm.DB {
		return DB.WithContext(ctx).Model(&ImageJob{}).Where("status IN ? AND created_at <= ?", []string{"queued", "submitting", "running", "downloading", "settling", "unknown"}, now-ImageJobReviewAfterSeconds)
	}
	var summary struct {
		Total    int64
		Reserved int64
	}
	if err = stuck().Select("COUNT(*) AS total, COALESCE(SUM(reserved_quota), 0) AS reserved").Scan(&summary).Error; err != nil {
		return nil, 0, 0, err
	}
	var jobs []ImageJob
	if err = stuck().Order("created_at ASC, id ASC").Offset(offset).Limit(limit).Find(&jobs).Error; err != nil {
		return nil, 0, 0, err
	}
	items = make([]ImageJobReview, 0, len(jobs))
	for _, job := range jobs {
		items = append(items, ImageJobReview{ID: job.ID, UserID: job.UserID, TokenID: job.TokenID, Status: job.Status, ErrorCode: job.ErrorCode, ChannelID: job.ChannelID, ImageProvider: job.ImageProvider, Model: job.logModelName(), Resolution: job.Resolution, ProviderTaskID: job.ProviderTaskID, ReservedQuota: job.ReservedQuota, PriceCents: job.PriceCents, CreatedAt: job.CreatedAt, UpdatedAt: job.UpdatedAt})
	}
	return items, summary.Total, summary.Reserved, nil
}

// RefundStuckImageJob 人工退款只接受超过核查时限仍未结束的任务；返回退款前的任务。
// 与 worker 并发时由结算事务的任务行锁决定先后，只会结算一次。
func RefundStuckImageJob(ctx context.Context, id string, now int64) (*ImageJob, error) {
	var job ImageJob
	if err := DB.WithContext(ctx).Select("status", "created_at").Where("id = ?", id).First(&job).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrImageJobNotFound
		}
		return nil, err
	}
	if !job.Terminal() && job.CreatedAt > now-ImageJobReviewAfterSeconds {
		return nil, ErrImageJobTooRecent
	}
	settled, err := RefundImageJob(ctx, id, ImageJobErrorManualRefund)
	if err != nil {
		return nil, err
	}
	if settled == nil {
		return nil, ErrImageJobSettled
	}
	return settled, nil
}
