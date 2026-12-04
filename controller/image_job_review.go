package controller

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/gin-gonic/gin"
)

// ListStuckImageJobs 列出超过 24 小时仍未结束、预扣仍占着的异步生图任务。
func ListStuckImageJobs(c *gin.Context) {
	pageInfo := common.GetPageQuery(c)
	items, total, reservedQuota, err := model.ListStuckImageJobs(c.Request.Context(), time.Now().Unix(), pageInfo.GetStartIdx(), pageInfo.GetPageSize())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, gin.H{"items": items, "total": total, "reserved_quota": reservedQuota, "page": pageInfo.GetPage(), "page_size": pageInfo.GetPageSize()})
}

// RefundStuckImageJob 人工退回一个超时未结束任务的预扣；不提供强制扣费。
func RefundStuckImageJob(c *gin.Context) {
	var request struct {
		Reason string `json:"reason"`
	}
	if err := common.DecodeJson(c.Request.Body, &request); err != nil {
		common.ApiErrorMsg(c, "请求参数无效")
		return
	}
	reason := strings.TrimSpace(request.Reason)
	if reason == "" || utf8.RuneCountInString(reason) > 200 {
		common.ApiErrorMsg(c, "退款原因须为 1 至 200 字")
		return
	}
	if !model.ImageJobAccountingSupported() {
		common.ApiErrorMsg(c, "异步图片金额同步暂不可用")
		return
	}
	job, err := model.RefundStuckImageJob(c.Request.Context(), c.Param("id"), time.Now().Unix())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	recordManageAuditFor(c, job.UserID, "image_job.refund", map[string]interface{}{
		"job_id":         job.ID,
		"quota":          job.ReservedQuota,
		"status":         job.Status,
		"reason":         reason,
		"target_user_id": job.UserID,
	})
	common.ApiSuccess(c, gin.H{"id": job.ID, "refunded_quota": job.ReservedQuota})
}
