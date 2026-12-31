package service

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// imageJobEchoAdapter 受理即成功；hold 在回应前拦截指定提示词的提交。
type imageJobEchoAdapter struct {
	mu      sync.Mutex
	posts   map[string]int
	picture []byte
	hold    func(r *http.Request, prompt string)
}

func (a *imageJobEchoAdapter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/result") {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(a.picture)
		return
	}
	var body map[string]any
	if r.Method != http.MethodPost || common.DecodeJson(r.Body, &body) != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	id, _ := body["job_id"].(string)
	prompt, _ := body["prompt"].(string)
	a.mu.Lock()
	a.posts[id]++
	a.mu.Unlock()
	if a.hold != nil {
		a.hold(r, prompt)
	}
	imageJobJSON(w, 202, map[string]any{"id": id, "status": "succeeded", "provider_task_id": "up-" + id, "image_count": 1})
}

func createImageJobs(t *testing.T, s *ImageJobService, tokenID int, prompt string, count int) []string {
	t.Helper()
	ids := make([]string, 0, count)
	for i := range count {
		job, _, err := s.Create(context.Background(), tokenID, model.ImageJobRequest{ClientRequestID: prompt + "-" + strconv.Itoa(i), ClientSessionID: "s", Prompt: prompt})
		require.NoError(t, err)
		ids = append(ids, job.ID)
	}
	return ids
}

func startImageJobRun(t *testing.T, s *ImageJobService) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("任务推进未随 context 结束退出")
		}
	})
	t.Cleanup(stop)
	return stop
}

func countImageJobs(status string) int64 {
	var count int64
	model.DB.Model(&model.ImageJob{}).Where("status = ?", status).Count(&count)
	return count
}

func countImageJobLogs() int64 {
	var count int64
	model.LOG_DB.Model(&model.Log{}).Where("request_id LIKE ?", "imagejob_%").Count(&count)
	return count
}

func TestImageJobStuckTaskDoesNotHoldBackOtherTasksOrLogProjection(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	adapter := &imageJobEchoAdapter{posts: map[string]int{}, picture: imageJobPNG(t, 1024, 1024)}
	adapter.hold = func(r *http.Request, prompt string) {
		if prompt != "stuck" {
			return
		}
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}
	s, token, _ := imageJobServiceFixture(t, adapter.ServeHTTP)
	t.Cleanup(func() { close(release) })
	s.PollInterval = 50 * time.Millisecond
	stuck := createImageJobs(t, s, token.Id, "stuck", 1)[0]
	startImageJobRun(t, s)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("卡住的任务没有被领取")
	}

	createImageJobs(t, s, token.Id, "healthy", 3)
	require.Eventually(t, func() bool { return countImageJobs("succeeded") == 3 && countImageJobLogs() == 3 }, 5*time.Second, 20*time.Millisecond)

	current, err := model.GetImageJob(context.Background(), token.Id, stuck)
	require.NoError(t, err)
	assert.Equal(t, "submitting", current.Status)
	assert.Equal(t, 200000, current.ReservedQuota)
}

func TestImageJobWorkersRunInParallelAndChargeEachTaskOnce(t *testing.T) {
	var mu sync.Mutex
	arrived := 0
	allBusy := make(chan struct{})
	adapter := &imageJobEchoAdapter{posts: map[string]int{}, picture: imageJobPNG(t, 1024, 1024)}
	adapter.hold = func(_ *http.Request, _ string) {
		mu.Lock()
		arrived++
		if arrived == imageJobWorkers {
			close(allBusy)
		}
		mu.Unlock()
		// 只有全部 worker 同时在提交才放行；串行推进会在这里超时。
		select {
		case <-allBusy:
		case <-time.After(5 * time.Second):
			t.Error("提交没有并发进行")
		}
	}
	s, token, _ := imageJobServiceFixture(t, adapter.ServeHTTP)
	// 轮询周期远大于测试时长：积压任务必须连续领完，不能一周期一个。
	s.PollInterval = time.Hour
	require.NoError(t, model.DB.Model(token).Update("remain_quota", 1300000).Error)
	ids := createImageJobs(t, s, token.Id, "parallel", 6)
	stop := startImageJobRun(t, s)
	require.Eventually(t, func() bool { return countImageJobs("succeeded") == 6 }, 10*time.Second, 20*time.Millisecond)
	stop()
	require.NoError(t, s.RunOnce(context.Background()))

	for _, id := range ids {
		assert.Equal(t, 1, adapter.posts[id])
	}
	require.NoError(t, model.DB.First(token, token.Id).Error)
	assert.Equal(t, 100000, token.RemainQuota)
	assert.Equal(t, 1200000, token.UsedQuota)
	var user model.User
	require.NoError(t, model.DB.First(&user, token.UserId).Error)
	assert.Equal(t, 3800000, user.Quota)
	assert.Equal(t, 1200000, user.UsedQuota)
	assert.Equal(t, 6, user.RequestCount)
	assert.Equal(t, int64(6), countImageJobLogs())
}

func TestImageJobFailedStepStillProjectsLogsCleansFilesAndBacksOff(t *testing.T) {
	s, token, _ := imageJobServiceFixture(t, nil)
	s.PollInterval = 3 * time.Second
	ids := createImageJobs(t, s, token.Id, "maintenance", 3)
	broken, unprojected, expired := ids[0], ids[1], ids[2]
	settling := map[string]any{"status": "settling", "channel_id": 3, "result_hash": "h", "bytes": 1, "actual_size": "1024x1024", "output_format": "png"}
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id IN ?", ids).Updates(settling).Error)
	require.NoError(t, model.SettleImageJob(context.Background(), unprojected, true, ""))
	require.NoError(t, model.SettleImageJob(context.Background(), expired, false, "provider_rejected"))
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", expired).Update("expires_at", time.Now().Unix()-1).Error)

	started := time.Now().Unix()
	// broken 缺结果文件，这一步必然报错。
	require.ErrorContains(t, s.RunOnce(context.Background()), broken)

	assert.Equal(t, int64(1), countImageJobLogs())
	_, err := os.Stat(filepath.Join(s.DataDir, "requests", expired))
	assert.ErrorIs(t, err, os.ErrNotExist)
	current, err := model.GetImageJob(context.Background(), token.Id, broken)
	require.NoError(t, err)
	assert.Empty(t, current.LeaseOwner)
	assert.GreaterOrEqual(t, current.NextPollAt, started+30)
}

func TestImageJobPollsUnknownTasksLessOftenThanRunningTasks(t *testing.T) {
	for _, tc := range []struct {
		status             string
		minDelay, maxDelay int64
	}{{"running", 3, 4}, {"unknown", 30, 31}} {
		t.Run(tc.status, func(t *testing.T) {
			s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				require.NoError(t, common.DecodeJson(r.Body, &body))
				imageJobJSON(w, 202, map[string]any{"id": body["job_id"], "status": tc.status})
			})
			s.PollInterval = 3 * time.Second
			id := createImageJobs(t, s, token.Id, "poll", 1)[0]
			before := time.Now().Unix()
			require.NoError(t, s.RunOnce(context.Background()))
			after := time.Now().Unix()
			current, err := model.GetImageJob(context.Background(), token.Id, id)
			require.NoError(t, err)
			assert.Equal(t, tc.status, current.Status)
			assert.GreaterOrEqual(t, current.NextPollAt, before+tc.minDelay)
			assert.LessOrEqual(t, current.NextPollAt, after+tc.maxDelay)
		})
	}
}

func TestImageJobAutoRefundsOnlyOldUnknownTasksTheAdapterConfirms(t *testing.T) {
	picture := imageJobPNG(t, 1024, 1024)
	unknown := map[string]any{"status": "unknown"}
	for _, tc := range []struct {
		name          string
		age           time.Duration
		jobStatus     string
		providerID    string
		httpStatus    int
		reply         map[string]any
		switchOff     bool
		finalStatus   string
		finalErrCode  string
		finalReserved int
		finalCharged  int
		posts         int32
	}{
		{name: "满三天仍未知", age: 73 * time.Hour, jobStatus: "unknown", httpStatus: 200, reply: unknown, finalStatus: "failed", finalErrCode: "image_unknown_expired"},
		{name: "满三天查无此任务不再重新提交", age: 73 * time.Hour, jobStatus: "unknown", httpStatus: 404, reply: map[string]any{"error": map[string]any{"code": "image_task_not_found"}}, finalStatus: "failed", finalErrCode: "image_unknown_expired"},
		{name: "未满三天", age: 71 * time.Hour, jobStatus: "unknown", httpStatus: 200, reply: unknown, finalStatus: "unknown", finalReserved: 200000},
		{name: "适配服务不可用", age: 73 * time.Hour, jobStatus: "unknown", httpStatus: 503, reply: map[string]any{"error": map[string]any{"code": "image_task_store_unavailable"}}, finalStatus: "unknown", finalReserved: 200000},
		{name: "路由配错的 404", age: 73 * time.Hour, jobStatus: "unknown", providerID: "up", httpStatus: 404, reply: map[string]any{"error": map[string]any{"code": "not_found"}}, finalStatus: "unknown", finalReserved: 200000},
		{name: "网关还没记为未知", age: 73 * time.Hour, jobStatus: "running", providerID: "up", httpStatus: 200, reply: unknown, finalStatus: "unknown", finalReserved: 200000},
		{name: "自动退款关闭", age: 73 * time.Hour, jobStatus: "unknown", httpStatus: 200, reply: unknown, switchOff: true, finalStatus: "unknown", finalReserved: 200000},
		{name: "迟到的成功照常交付扣费", age: 73 * time.Hour, jobStatus: "unknown", providerID: "up", httpStatus: 200, reply: map[string]any{"status": "succeeded", "provider_task_id": "up", "image_count": 1}, finalStatus: "succeeded", finalCharged: 200000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			var jobID string
			s, token, server := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/result") {
					_, _ = w.Write(picture)
					return
				}
				if r.Method == http.MethodPost {
					posts.Add(1)
				}
				body := map[string]any{"id": jobID}
				for key, value := range tc.reply {
					body[key] = value
				}
				imageJobJSON(w, tc.httpStatus, body)
			})
			if tc.switchOff {
				t.Setenv("TWORK_IMAGE_TASKS_AUTO_REFUND_ENABLED", "false")
			}
			jobID = createImageJobs(t, s, token.Id, "old", 1)[0]
			require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", jobID).Updates(map[string]any{
				"status": tc.jobStatus, "provider_task_id": tc.providerID, "channel_id": 3, "adapter_base_url": server.URL + "/kie", "image_provider": "kie", "model_family": "flare", "attempted_channels": "[3]", "created_at": time.Now().Add(-tc.age).Unix(),
			}).Error)

			// 推进两步：第二步验证已退款的任务不会再退一次。
			for range 2 {
				err := s.RunOnce(context.Background())
				if tc.httpStatus == 200 {
					require.NoError(t, err)
				}
				require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", jobID).Update("next_poll_at", 0).Error)
				if tc.jobStatus == "running" {
					break
				}
			}

			current, err := model.GetImageJob(context.Background(), token.Id, jobID)
			require.NoError(t, err)
			assert.Equal(t, tc.finalStatus, current.Status)
			assert.Equal(t, tc.finalErrCode, current.ErrorCode)
			assert.Equal(t, tc.finalReserved, current.ReservedQuota)
			assert.Equal(t, tc.finalCharged, current.ChargedQuota)
			assert.Equal(t, tc.posts, posts.Load())
			require.NoError(t, model.DB.First(token, token.Id).Error)
			assert.Equal(t, 1000000-tc.finalReserved-tc.finalCharged, token.RemainQuota)
			var user model.User
			require.NoError(t, model.DB.First(&user, token.UserId).Error)
			assert.Equal(t, 5000000-tc.finalReserved-tc.finalCharged, user.Quota)
		})
	}
}

func TestImageJobRecordsChannelRejectsAcrossRetryableRejections(t *testing.T) {
	longMsg := strings.Repeat("超长错误", 90)
	s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		require.NoError(t, common.DecodeJson(r.Body, &body))
		id := body["job_id"].(string)
		switch {
		case strings.HasPrefix(r.URL.Path, "/kie/"):
			// 渠道 3（主渠道）：返回异步状态 failed + retryable + 402 原话。
			imageJobJSON(w, http.StatusAccepted, map[string]any{
				"id":               id,
				"status":           "failed",
				"error_code":       "kie_submit_rejected",
				"retryable":        true,
				"upstream_status":  402,
				"upstream_message": "余额不足",
			})
		case strings.HasPrefix(r.URL.Path, "/apimart/"):
			// 渠道 4（备用渠道）：同步 429 拒单并带超长原话，验证 submit 分支及 300 rune 截断兜底。
			imageJobJSON(w, http.StatusTooManyRequests, map[string]any{
				"error": map[string]any{
					"code":             "apimart_submit_rejected",
					"retryable":        true,
					"upstream_status":  429,
					"upstream_message": longMsg,
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	jobID := createImageJobs(t, s, token.Id, "reject-record", 1)[0]
	before := time.Now().Unix()

	// 第一步：渠道 3 拒单，任务打回 queued，记录第一条拒单原话。
	require.NoError(t, s.RunOnce(context.Background()))
	current, err := model.GetImageJob(context.Background(), token.Id, jobID)
	require.NoError(t, err)
	assert.Equal(t, "queued", current.Status)
	assert.Empty(t, current.ErrorCode)
	var rejects []model.ImageJobChannelReject
	require.NoError(t, common.UnmarshalJsonStr(current.ChannelRejects, &rejects))
	require.Len(t, rejects, 1)
	assert.Equal(t, 3, rejects[0].ChannelID)
	assert.Equal(t, "kie_submit_rejected", rejects[0].ErrorCode)
	assert.Equal(t, 402, rejects[0].UpstreamStatus)
	assert.Equal(t, "余额不足", rejects[0].UpstreamMessage)
	assert.GreaterOrEqual(t, rejects[0].At, before)

	// 第二步：渠道 4 拒单，任务打回 queued，追加第二条且截断超长 upstream_message。
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", jobID).Update("next_poll_at", 0).Error)
	require.NoError(t, s.RunOnce(context.Background()))
	current, err = model.GetImageJob(context.Background(), token.Id, jobID)
	require.NoError(t, err)
	assert.Equal(t, "queued", current.Status)
	assert.Empty(t, current.ErrorCode)
	rejects = nil
	require.NoError(t, common.UnmarshalJsonStr(current.ChannelRejects, &rejects))
	require.Len(t, rejects, 2)
	assert.Equal(t, 3, rejects[0].ChannelID)
	assert.Equal(t, 4, rejects[1].ChannelID)
	assert.Equal(t, "apimart_submit_rejected", rejects[1].ErrorCode)
	assert.Equal(t, 429, rejects[1].UpstreamStatus)
	assert.LessOrEqual(t, len([]rune(rejects[1].UpstreamMessage)), 300)
	assert.True(t, strings.HasSuffix(rejects[1].UpstreamMessage, "…"))

	// 第三步：所有渠道耗尽后按原逻辑结算失败，channel_rejects 保留两条记录供哨兵读取。
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", jobID).Update("next_poll_at", 0).Error)
	require.NoError(t, s.RunOnce(context.Background()))
	current, err = model.GetImageJob(context.Background(), token.Id, jobID)
	require.NoError(t, err)
	assert.Equal(t, "failed", current.Status)
	assert.Equal(t, "image_no_channel", current.ErrorCode)
	rejects = nil
	require.NoError(t, common.UnmarshalJsonStr(current.ChannelRejects, &rejects))
	require.Len(t, rejects, 2)
}

func TestImageJobChannelRejectsToleratesCorruptColumnAndOmitsEmptyUpstreamFields(t *testing.T) {
	s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		require.NoError(t, common.DecodeJson(r.Body, &body))
		imageJobJSON(w, http.StatusAccepted, map[string]any{
			"id":         body["job_id"],
			"status":     "failed",
			"error_code": "sub2api_hourly_limit",
			"retryable":  true,
		})
	})

	jobID := createImageJobs(t, s, token.Id, "corrupt-rejects", 1)[0]
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", jobID).Update("channel_rejects", "{bad-json").Error)

	require.NoError(t, s.RunOnce(context.Background()))
	current, err := model.GetImageJob(context.Background(), token.Id, jobID)
	require.NoError(t, err)
	assert.Equal(t, "queued", current.Status)
	assert.NotContains(t, current.ChannelRejects, "upstream_status")
	assert.NotContains(t, current.ChannelRejects, "upstream_message")
	var rejects []model.ImageJobChannelReject
	require.NoError(t, common.UnmarshalJsonStr(current.ChannelRejects, &rejects))
	require.Len(t, rejects, 1)
	assert.Equal(t, 3, rejects[0].ChannelID)
	assert.Equal(t, "sub2api_hourly_limit", rejects[0].ErrorCode)
	assert.Zero(t, rejects[0].UpstreamStatus)
	assert.Empty(t, rejects[0].UpstreamMessage)
}

func TestImageJobChannelRejectsHandlesNullHistoricalRow(t *testing.T) {
	s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		require.NoError(t, common.DecodeJson(r.Body, &body))
		imageJobJSON(w, http.StatusAccepted, map[string]any{
			"id":               body["job_id"],
			"status":           "failed",
			"error_code":       "kie_submit_rejected",
			"retryable":        true,
			"upstream_status":  402,
			"upstream_message": "余额不足",
		})
	})

	jobID := createImageJobs(t, s, token.Id, "null-rejects", 1)[0]
	require.NoError(t, model.DB.Exec("UPDATE image_jobs SET channel_rejects = NULL WHERE id = ?", jobID).Error)
	var isNull int
	require.NoError(t, model.DB.Raw("SELECT channel_rejects IS NULL FROM image_jobs WHERE id = ?", jobID).Scan(&isNull).Error)
	require.Equal(t, 1, isNull)

	require.NoError(t, s.RunOnce(context.Background()))
	current, err := model.GetImageJob(context.Background(), token.Id, jobID)
	require.NoError(t, err)
	assert.Equal(t, "queued", current.Status)
	var rejects []model.ImageJobChannelReject
	require.NoError(t, common.UnmarshalJsonStr(current.ChannelRejects, &rejects))
	require.Len(t, rejects, 1)
	assert.Equal(t, 3, rejects[0].ChannelID)
	assert.Equal(t, "kie_submit_rejected", rejects[0].ErrorCode)
	assert.Equal(t, 402, rejects[0].UpstreamStatus)
	assert.Equal(t, "余额不足", rejects[0].UpstreamMessage)
}
