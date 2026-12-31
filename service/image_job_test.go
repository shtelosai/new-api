package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func imageJobServiceFixture(t *testing.T, handler http.HandlerFunc) (*ImageJobService, *model.Token, *httptest.Server) {
	t.Helper()
	t.Setenv("TWORK_IMAGE_TASKS_ENABLED", "true")
	previousDB, previousLog := model.DB, model.LOG_DB
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "jobs.sqlite")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	model.DB = db
	model.LOG_DB = db
	require.NoError(t, db.AutoMigrate(&model.ImageJob{}, &model.ImageJobProjection{}, &model.ImageJobLogReceipt{}, &model.Token{}, &model.User{}, &model.Channel{}, &model.Ability{}, &model.TokenModelChannel{}, &model.ChannelModelDisabled{}, &model.Log{}))
	t.Cleanup(func() { model.DB = previousDB; model.LOG_DB = previousLog; require.NoError(t, sqlDB.Close()) })
	server := &httptest.Server{URL: "http://adapter.example"}
	if handler != nil {
		server = httptest.NewServer(handler)
		t.Cleanup(server.Close)
	}
	user := model.User{Id: 1, Username: "test-images", Status: common.UserStatusEnabled, Group: "default", Quota: 5000000}
	require.NoError(t, db.Create(&user).Error)
	token := &model.Token{Id: 2, UserId: 1, Key: "images-key", Status: common.TokenStatusEnabled, ExpiredTime: -1, Group: "default", RemainQuota: 1000000}
	require.NoError(t, db.Create(token).Error)
	for i, provider := range []string{"kie", "apimart"} {
		ch := model.Channel{Id: 3 + i, Status: common.ChannelStatusEnabled, Key: "private-adapter-key", BaseURL: common.GetPointer(server.URL + "/" + provider), Group: "default", Models: "twork-image-flare-async", Priority: common.GetPointer(int64(200 - i*100)), Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"` + provider + `","twork_image_family":"flare"}`)}
		require.NoError(t, db.Create(&ch).Error)
		require.NoError(t, db.Create(&model.Ability{Group: "default", Model: ch.Models, ChannelId: ch.Id, Enabled: true}).Error)
		require.NoError(t, db.Create(&model.TokenModelChannel{TokenId: token.Id, ModelId: ch.Models, ChannelId: ch.Id}).Error)
	}
	s, err := NewImageJobService(t.TempDir(), server.Client())
	require.NoError(t, err)
	s.PollInterval = time.Nanosecond
	return s, token, server
}

func imageJobPNG(t *testing.T, width, height int) []byte {
	t.Helper()
	var b bytes.Buffer
	require.NoError(t, png.Encode(&b, image.NewNRGBA(image.Rect(0, 0, width, height))))
	return b.Bytes()
}
func imageJobJSON(w http.ResponseWriter, status int, v any) {
	b, _ := common.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func TestSunburstFallbackAcrossFourRoutesRetainsOneTaskAndCharge(t *testing.T) {
	var paths, models []string
	var id string
	picture := imageJobPNG(t, 1024, 1024)
	s, token, server := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/result") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(picture)
			return
		}
		var body map[string]any
		require.NoError(t, common.DecodeJson(r.Body, &body))
		if id != "" {
			assert.Equal(t, id, body["job_id"])
		}
		id = body["job_id"].(string)
		paths = append(paths, r.URL.Path)
		models = append(models, body["model"].(string))
		assert.NotContains(t, body, "quality", "2.5 渠道没填画质就不传")
		if len(paths) < 4 {
			imageJobJSON(w, 202, map[string]any{"id": id, "status": "failed", "retryable": true, "error_code": "kie_submit_rejected"})
			return
		}
		imageJobJSON(w, 202, map[string]any{"id": id, "status": "succeeded", "provider_task_id": "accepted-once", "image_count": 1})
	})
	for _, table := range []any{&model.TokenModelChannel{}, &model.Ability{}, &model.Channel{}} {
		require.NoError(t, model.DB.Where("1 = 1").Delete(table).Error)
	}
	for i, route := range []string{"kie-sunburst", "apimart-sunburst", "kie-flare", "apimart-flare"} {
		parts := strings.Split(route, "-")
		name := "twork-image-" + parts[1] + "-async"
		channel := model.Channel{Id: i + 3, Status: common.ChannelStatusEnabled, Key: "adapter-key", Models: name, Group: "default", BaseURL: common.GetPointer(server.URL + "/" + route), Priority: common.GetPointer(int64(400 - i*100)), Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"` + parts[0] + `","twork_image_family":"` + parts[1] + `"}`)}
		require.NoError(t, model.DB.Create(&channel).Error)
		require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: name, ChannelId: channel.Id, Enabled: true}).Error)
		require.NoError(t, model.DB.Create(&model.TokenModelChannel{TokenId: token.Id, ModelId: name, ChannelId: channel.Id}).Error)
	}
	job, _, err := s.Create(context.Background(), token.Id, model.ImageJobRequest{ClientRequestID: "four-routes", ClientSessionID: "s", Prompt: "杯子", OutputFormat: "png"})
	require.NoError(t, err)
	for range 5 {
		require.NoError(t, s.RunOnce(context.Background()))
	}
	assert.Equal(t, []string{"/kie-sunburst/v1/image-tasks", "/apimart-sunburst/v1/image-tasks", "/kie-flare/v1/image-tasks", "/apimart-flare/v1/image-tasks"}, paths)
	assert.Equal(t, []string{"gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", "gpt-image-2.5-flare", "gpt-image-2.5-flare"}, models)
	current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, "succeeded", current.Status)
	assert.Equal(t, 200000, current.ChargedQuota)
	var count int64
	require.NoError(t, model.LOG_DB.Model(&model.Log{}).Where("request_id = ?", "imagejob_"+job.ID).Count(&count).Error)
	assert.Equal(t, int64(1), count)
}

func TestImageJobWorkerRestartRetrievesSameTaskAndChargesExactlyOnce(t *testing.T) {
	var posts atomic.Int32
	var jobID string
	picture := imageJobPNG(t, 1024, 1024)
	s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer private-adapter-key", r.Header.Get("Authorization"))
		if r.Method == "POST" {
			posts.Add(1)
			var b map[string]any
			require.NoError(t, common.DecodeJson(r.Body, &b))
			jobID = b["job_id"].(string)
			assert.Equal(t, "gpt-image-2.5-flare", b["model"])
			assert.Equal(t, "1k", b["resolution"])
			_, exists := b["output_format"]
			assert.False(t, exists)
			imageJobJSON(w, 202, map[string]any{"id": jobID, "status": "running", "provider_task_id": "upstream-1"})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/result") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(picture)
			return
		}
		imageJobJSON(w, 200, map[string]any{"id": jobID, "status": "succeeded", "provider_task_id": "upstream-1", "image_count": 1, "actual_size": "1024x1024", "output_format": "png"})
	})
	request := model.ImageJobRequest{ClientRequestID: "restart", ClientSessionID: "session", Prompt: "蓝杯子"}
	job, _, err := s.Create(context.Background(), token.Id, request)
	require.NoError(t, err)
	require.NoError(t, s.RunOnce(context.Background()))
	current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, "running", current.Status)
	// 重建服务对象模拟进程丢失全部内存，仅使用主库和持久卷恢复。
	resumed, err := NewImageJobService(s.DataDir, s.Client)
	require.NoError(t, err)
	resumed.PollInterval = time.Nanosecond
	require.NoError(t, resumed.RunOnce(context.Background()))
	require.NoError(t, resumed.RunOnce(context.Background()))
	current, err = model.GetImageJob(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, "succeeded", current.Status)
	assert.Equal(t, 200000, current.ChargedQuota)
	assert.Equal(t, int32(1), posts.Load())
	require.NoError(t, model.DB.Model(&model.Token{}).Where("id = ?", token.Id).Update("remain_quota", 0).Error)
	replay, created, err := resumed.Create(context.Background(), token.Id, request)
	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, job.ID, replay.ID)
	b, mime, err := resumed.Result(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, picture, b)
	assert.Equal(t, "image/png", mime)
	_, _, err = resumed.Result(context.Background(), 999, job.ID)
	assert.ErrorIs(t, err, model.ErrImageJobNotFound)
	var count int64
	require.NoError(t, model.LOG_DB.Model(&model.Log{}).Where("request_id = ?", "imagejob_"+job.ID).Count(&count).Error)
	assert.Equal(t, int64(1), count)
}

func TestImageJobFallbackRequiresExplicitNotAccepted(t *testing.T) {
	for _, tc := range []struct {
		name          string
		retryable     bool
		status        string
		expectedPosts int
	}{{"明确拒绝", true, "failed", 2}, {"受理未知", false, "unknown", 1}, {"受理后失败", true, "failed", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			var id string
			s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "POST" {
					posts.Add(1)
					var b map[string]any
					require.NoError(t, common.DecodeJson(r.Body, &b))
					id = b["job_id"].(string)
				}
				providerID := ""
				if tc.name == "受理后失败" {
					providerID = "already-accepted"
				}
				result := map[string]any{"id": id, "status": tc.status, "retryable": tc.retryable, "error_code": "kie_submit_rejected", "provider_task_id": providerID}
				if strings.HasPrefix(r.URL.Path, "/apimart/") {
					result["status"] = "running"
					result["provider_task_id"] = "apimart-accepted"
				}
				code := 200
				if r.Method == "POST" {
					code = 202
				}
				imageJobJSON(w, code, result)
			})
			job, _, err := s.Create(context.Background(), token.Id, model.ImageJobRequest{ClientRequestID: "fallback", ClientSessionID: "s", Prompt: "杯子"})
			require.NoError(t, err)
			require.NoError(t, s.RunOnce(context.Background()))
			require.NoError(t, s.RunOnce(context.Background()))
			assert.Equal(t, int32(tc.expectedPosts), posts.Load())
			current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
			require.NoError(t, err)
			if tc.name == "明确拒绝" {
				assert.Equal(t, 4, current.ChannelID)
				assert.Equal(t, "running", current.Status)
			} else if tc.name == "受理未知" {
				assert.Equal(t, "unknown", current.Status)
				assert.Equal(t, 200000, current.ReservedQuota)
			} else {
				assert.Equal(t, "failed", current.Status)
				assert.Zero(t, current.ReservedQuota)
			}
		})
	}
}

func TestImageJobResolutionValidationUsesNativeTableAndFullDecode(t *testing.T) {
	r := model.ImageJobRequest{Size: "1:1", Resolution: "4k", Background: "opaque"}
	actual, format, err := ValidateImageJobResult(imageJobPNG(t, 2880, 2880), r, "apimart", "")
	require.NoError(t, err)
	assert.Equal(t, "2880x2880", actual)
	assert.Equal(t, "png", format)
	_, _, err = ValidateImageJobResult(imageJobPNG(t, 2048, 2048), r, "apimart", "")
	assert.EqualError(t, err, "image_resolution_mismatch")
	b := imageJobPNG(t, 1024, 1024)
	_, _, err = ValidateImageJobResult(b[:40], model.ImageJobRequest{Size: "1:1", Resolution: "1k"}, "kie", "")
	assert.EqualError(t, err, "image_result_invalid")
	actual, _, err = ValidateImageJobResult(imageJobPNG(t, 1254, 1254), model.ImageJobRequest{Size: "1:1", Resolution: "1k"}, "kie", "")
	require.NoError(t, err)
	assert.Equal(t, "1254x1254", actual)
}

func TestImageJobLogProjectionRetriesAcrossDatabasesWithoutDoubleLog(t *testing.T) {
	s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) })
	job, _, err := s.Create(context.Background(), token.Id, model.ImageJobRequest{ClientRequestID: "log-retry", ClientSessionID: "s", Prompt: "杯子"})
	require.NoError(t, err)
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"status": "settling", "channel_id": 3, "result_hash": "h", "bytes": 1, "actual_size": "1024x1024", "output_format": "png"}).Error)
	require.NoError(t, model.SettleImageJob(context.Background(), job.ID, true, ""))
	logDB, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "logs.sqlite")), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, logDB.AutoMigrate(&model.Log{}, &model.ImageJobLogReceipt{}))
	previous := model.LOG_DB
	model.LOG_DB = logDB
	t.Cleanup(func() { model.LOG_DB = previous; db, _ := logDB.DB(); db.Close() })
	require.NoError(t, logDB.Callback().Create().Before("gorm:create").Register("fail_image_log", func(tx *gorm.DB) {
		if tx.Statement.Table == "logs" {
			tx.AddError(errors.New("log storage unavailable"))
		}
	}))
	require.Error(t, model.ProjectImageJobLogs(context.Background()))
	var receipts int64
	require.NoError(t, logDB.Model(&model.ImageJobLogReceipt{}).Count(&receipts).Error)
	assert.Zero(t, receipts)
	require.NoError(t, logDB.Callback().Create().Remove("fail_image_log"))
	require.NoError(t, model.ProjectImageJobLogs(context.Background()))
	// 模拟跨库日志已提交，但主库 outbox 标记未落盘后重启。
	require.NoError(t, model.DB.Model(&model.ImageJobProjection{}).Where("job_id = ?", job.ID).Update("completed_at", 0).Error)
	require.NoError(t, model.ProjectImageJobLogs(context.Background()))
	var logs []model.Log
	require.NoError(t, logDB.Find(&logs).Error)
	require.Len(t, logs, 1)
	assert.Equal(t, 200000, logs[0].Quota)
}

func TestImageJobKieRejectsDownscaledOrWrongRatioWithoutAssumingExactPixels(t *testing.T) {
	for _, tc := range []struct {
		resolution, size string
		width, height    int
		valid            bool
	}{{"1k", "1:1", 1024, 1024, true}, {"1k", "1:1", 1254, 1254, true}, {"1k", "1:1", 512, 512, false}, {"2k", "1:1", 1024, 1024, false}, {"2k", "1:1", 2048, 2048, true}, {"4k", "1:1", 2048, 2048, false}, {"4k", "1:1", 2880, 2880, true}, {"1k", "9:16", 1024, 1024, false}} {
		_, _, err := ValidateImageJobResult(imageJobPNG(t, tc.width, tc.height), model.ImageJobRequest{Resolution: tc.resolution, Size: tc.size}, "kie", "")
		if tc.valid {
			assert.NoError(t, err)
		} else {
			assert.EqualError(t, err, "image_resolution_mismatch")
		}
	}
}

func TestImageJobSettlingWaitsForDurableResultAndExpirationNeverRegenerates(t *testing.T) {
	s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("恢复结算和过期领取不应联系上游")
		w.WriteHeader(500)
	})
	request := model.ImageJobRequest{ClientRequestID: "durable", ClientSessionID: "s", Prompt: "杯子"}
	job, _, err := s.Create(context.Background(), token.Id, request)
	require.NoError(t, err)
	picture := imageJobPNG(t, 1024, 1024)
	hash := fmt.Sprintf("%x", sha256.Sum256(picture))
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"status": "settling", "channel_id": 3, "result_hash": hash, "bytes": len(picture), "actual_size": "1024x1024", "output_format": "png"}).Error)
	require.Error(t, s.RunOnce(context.Background()))
	current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Zero(t, current.ChargedQuota)
	assert.Equal(t, 200000, current.ReservedQuota)
	require.NoError(t, s.writeImmutable("results", job.ID, picture))
	require.NoError(t, s.RunOnce(context.Background()))
	current, err = model.GetImageJob(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, "succeeded", current.Status)
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", job.ID).Update("expires_at", time.Now().Unix()-1).Error)
	s.lastCleanup.Store(0)
	require.NoError(t, s.cleanup(context.Background()))
	_, _, err = s.Result(context.Background(), token.Id, job.ID)
	assert.EqualError(t, err, "image_result_expired")
	_, err = os.Stat(filepath.Join(s.DataDir, "results", job.ID))
	assert.True(t, os.IsNotExist(err))
	replay, created, err := s.Create(context.Background(), token.Id, request)
	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, job.ID, replay.ID)
	assert.False(t, replay.View().CanDownload)
}

func TestImageJobFreshUnknownWithExpiredResultKeepsReservation(t *testing.T) {
	var posts atomic.Int32
	var jobID string
	s, token, _ := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			posts.Add(1)
			var payload map[string]any
			require.NoError(t, common.DecodeJson(r.Body, &payload))
			jobID = payload["job_id"].(string)
		}
		imageJobJSON(w, 200, map[string]any{"id": jobID, "status": "unknown", "result_expired": true})
	})
	job, _, err := s.Create(context.Background(), token.Id, model.ImageJobRequest{ClientRequestID: "expired-unknown", ClientSessionID: "s", Prompt: "杯子"})
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, s.RunOnce(context.Background()))
	}
	current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, "unknown", current.Status)
	assert.Equal(t, 200000, current.ReservedQuota)
	assert.Zero(t, current.ChargedQuota)
	require.NoError(t, model.DB.First(token, token.Id).Error)
	assert.Equal(t, 800000, token.RemainQuota)
	assert.Equal(t, int32(1), posts.Load())
}

func TestImageJobSub2APIResultRatioAndRejectionContract(t *testing.T) {
	for _, tc := range []struct {
		ratio         string
		width, height int
		valid         bool
	}{
		{"1:1", 1254, 1254, true}, {"16:9", 1672, 941, true}, {"4:3", 1448, 1086, true}, {"auto", 1536, 1024, true},
		{"1:1", 1030, 1000, true}, {"1:1", 1031, 1000, false}, {"16:9", 1254, 1254, false},
	} {
		t.Run(fmt.Sprintf("%s-%dx%d", tc.ratio, tc.width, tc.height), func(t *testing.T) {
			_, format, err := ValidateImageJobResult(imageJobPNG(t, tc.width, tc.height), model.ImageJobRequest{Size: tc.ratio, Resolution: "1k"}, "sub2api", "")
			if tc.valid {
				require.NoError(t, err)
				assert.Equal(t, "png", format)
			} else {
				require.EqualError(t, err, "image_resolution_mismatch")
			}
		})
	}
	assert.True(t, imageJobDefinitelyNotAccepted("sub2api_submit_rejected"))
	assert.True(t, imageJobDefinitelyNotAccepted("sub2api_hourly_limit"))
	assert.False(t, imageJobDefinitelyNotAccepted("image_submission_unknown"))
	_, _, err := ValidateImageJobResult([]byte("invalid"), model.ImageJobRequest{Size: "auto", Resolution: "1k"}, "sub2api", "")
	require.EqualError(t, err, "image_result_invalid")
}

func TestImageJobSub2APIFailoverToKieChargesOnce(t *testing.T) {
	for _, code := range []string{"sub2api_submit_rejected", "sub2api_ratio_mismatch"} {
		t.Run(code, func(t *testing.T) {
			s, token, _ := imageJobServiceFixture(t, nil)
			for _, table := range []any{&model.TokenModelChannel{}, &model.Ability{}, &model.Channel{}} {
				require.NoError(t, model.DB.Where("1 = 1").Delete(table).Error)
			}
			for i, provider := range []string{"apimart", "sub2api", "kie"} {
				id := []int{204, 205, 203}[i]
				name := "twork-image-sunburst-async"
				ch := model.Channel{Id: id, Status: common.ChannelStatusEnabled, Key: "test", Models: name, Group: "default", BaseURL: common.GetPointer("http://adapter.example/" + provider), Priority: common.GetPointer(int64(400 - i*100)), Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"` + provider + `","twork_image_family":"sunburst"}`)}
				require.NoError(t, model.DB.Create(&ch).Error)
				require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: name, ChannelId: id, Enabled: true}).Error)
				require.NoError(t, model.DB.Create(&model.TokenModelChannel{TokenId: token.Id, ModelId: name, ChannelId: id}).Error)
			}
			picture := imageJobPNG(t, 1024, 1024)
			paths := []string{}
			var adapterID string
			s.Client = &http.Client{Transport: claudeAgentProbeRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				if strings.HasSuffix(req.URL.Path, "/result") {
					w.Write(picture)
					return w.Result(), nil
				}
				status := 200
				if req.Method == "POST" {
					var body map[string]any
					require.NoError(t, common.DecodeJson(req.Body, &body))
					adapterID = body["job_id"].(string)
					paths = append(paths, req.URL.Path)
					status = 202
				}
				result := map[string]any{"id": adapterID, "status": "failed", "retryable": true, "error_code": "apimart_submit_rejected", "provider_task_id": ""}
				if strings.HasPrefix(req.URL.Path, "/sub2api/") {
					result["error_code"] = code
					if req.Method == "POST" {
						result["status"] = "submitting"
						result["retryable"] = false
						result["error_code"] = ""
					}
				}
				if strings.HasPrefix(req.URL.Path, "/kie/") {
					result = map[string]any{"id": adapterID, "status": "succeeded", "image_count": 1, "provider_task_id": "kie-accepted"}
				}
				imageJobJSON(w, status, result)
				return w.Result(), nil
			})}
			job, _, err := s.Create(context.Background(), token.Id, model.ImageJobRequest{ClientRequestID: "fallback", ClientSessionID: "s", Prompt: "image", Size: "1:1", Resolution: "1k"})
			require.NoError(t, err)
			for _, id := range []int{204, 205} {
				require.NoError(t, s.RunOnce(context.Background()))
				if id == 205 {
					submitting, err := model.GetImageJob(context.Background(), token.Id, job.ID)
					require.NoError(t, err)
					assert.Equal(t, "running", submitting.Status)
					assert.Empty(t, submitting.ProviderTaskID)
					require.NoError(t, s.RunOnce(context.Background()))
				}
				current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
				require.NoError(t, err)
				assert.Equal(t, id, current.ChannelID)
				assert.Equal(t, "queued", current.Status)
				assert.Empty(t, current.ProviderTaskID)
				assert.Zero(t, current.ChargedQuota)
			}
			require.NoError(t, s.RunOnce(context.Background()))
			require.NoError(t, s.RunOnce(context.Background()))
			current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
			require.NoError(t, err)
			assert.Equal(t, 203, current.ChannelID)
			assert.Equal(t, "succeeded", current.Status)
			assert.Equal(t, 200000, current.ChargedQuota)
			assert.Equal(t, []string{"/apimart/v1/image-tasks", "/sub2api/v1/image-tasks", "/kie/v1/image-tasks"}, paths)
			var count int64
			require.NoError(t, model.LOG_DB.Model(&model.Log{}).Where("request_id = ?", "imagejob_"+job.ID).Count(&count).Error)
			assert.Equal(t, int64(1), count)
		})
	}
}

func TestCanvasImageJobDownloadsResultAndChargesModelPrice(t *testing.T) {
	var jobID string
	picture := imageJobPNG(t, 1376, 768)
	s, token, server := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		assert.True(t, strings.HasPrefix(r.URL.Path, "/supergpt/"))
		if r.Method == "POST" {
			var b map[string]any
			require.NoError(t, common.DecodeJson(r.Body, &b))
			jobID = b["job_id"].(string)
			assert.Equal(t, "gemini-3.1-flash-image", b["model"])
			assert.Equal(t, "max", b["quality"], "画布画质不受对话上限影响")
			imageJobJSON(w, 202, map[string]any{"id": jobID, "status": "queued"})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/result") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(picture)
			return
		}
		imageJobJSON(w, 200, map[string]any{"id": jobID, "status": "succeeded", "provider_task_id": jobID, "image_count": 1, "actual_size": "1376x768", "output_format": "png"})
	})
	name := "twork-canvas-gemini-3.1-flash-image"
	ch := model.Channel{Id: 20, Status: common.ChannelStatusEnabled, Key: "private-adapter-key", BaseURL: common.GetPointer(server.URL + "/supergpt"), Group: "default", Models: name, Priority: common.GetPointer(int64(100)),
		Setting: common.GetPointer(`{"twork_runtime":"image_model","twork_image_version":"","twork_image_model":{"display_name":"Gemini 3.1 Flash Image","prices_cents":{"1k":10,"2k":20,"4k":40},"sizes":["1:1","16:9","9:16"],"edit":true,"mask":false,"max_references":4,"sort_order":1}}`)}
	require.NoError(t, model.DB.Create(&ch).Error)
	require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: name, ChannelId: ch.Id, Enabled: true}).Error)
	job, _, err := s.Create(context.Background(), token.Id, model.ImageJobRequest{ClientRequestID: "canvas", ClientSessionID: "session", Prompt: "杯子", Model: "gemini-3.1-flash-image", Size: "16:9", Resolution: "1k", Quality: "max"})
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		require.NoError(t, s.RunOnce(context.Background()))
	}
	current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, "succeeded", current.Status)
	assert.Equal(t, "1376x768", current.ActualSize)
	assert.Equal(t, 50000, current.ChargedQuota)
	b, _, err := s.Result(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, picture, b)
}

func TestChatImageJobUsesGPTImage26AndFallsBackFromAPIMartToSupergpt(t *testing.T) {
	var models []string
	var jobID string
	picture := imageJobPNG(t, 1672, 941)
	s, token, server := imageJobServiceFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			var b map[string]any
			require.NoError(t, common.DecodeJson(r.Body, &b))
			jobID = b["job_id"].(string)
			models = append(models, strings.Split(r.URL.Path, "/")[1]+":"+b["model"].(string)+":"+fmt.Sprint(b["quality"]))
			if strings.HasPrefix(r.URL.Path, "/apimart26/") {
				imageJobJSON(w, 503, map[string]any{"error": map[string]any{"code": "apimart_submit_rejected", "retryable": true}})
				return
			}
			imageJobJSON(w, 202, map[string]any{"id": jobID, "status": "queued"})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/result") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(picture)
			return
		}
		imageJobJSON(w, 200, map[string]any{"id": jobID, "status": "succeeded", "provider_task_id": jobID, "image_count": 1, "actual_size": "1672x941", "output_format": "png"})
	})
	for _, c := range []struct {
		id       int
		route    string
		provider string
		priority int64
	}{{30, "apimart26", "apimart", 500}, {31, "supergpt", "supergpt", 400}} {
		name := "twork-image-sunburst-async"
		ch := model.Channel{Id: c.id, Status: common.ChannelStatusEnabled, Key: "private-adapter-key", BaseURL: common.GetPointer(server.URL + "/" + c.route), Group: "default", Models: name, Priority: common.GetPointer(c.priority),
			Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"` + c.provider + `","twork_image_family":"sunburst","twork_image_version":"2.6"}`)}
		require.NoError(t, model.DB.Create(&ch).Error)
		require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: name, ChannelId: ch.Id, Enabled: true}).Error)
		require.NoError(t, model.DB.Create(&model.TokenModelChannel{TokenId: token.Id, ModelId: name, ChannelId: ch.Id}).Error)
	}
	job, _, err := s.Create(context.Background(), token.Id, model.ImageJobRequest{ClientRequestID: "chat-26", ClientSessionID: "session", Prompt: "杯子", Size: "16:9", Resolution: "1k", Quality: "high"})
	require.NoError(t, err)
	for i := 0; i < 4; i++ {
		require.NoError(t, s.RunOnce(context.Background()))
	}
	current, err := model.GetImageJob(context.Background(), token.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, "succeeded", current.Status)
	assert.Equal(t, 200000, current.ChargedQuota)
	assert.Equal(t, "supergpt", current.ImageProvider)
	assert.Equal(t, []string{"apimart26:gpt-image-2.6-sunburst:medium", "supergpt:gpt-image-2.6-sunburst:medium"}, models)
}

func TestSupergptResultChecksRatioAndRejectsDownscale(t *testing.T) {
	_, _, err := ValidateImageJobResult(imageJobPNG(t, 1672, 941), model.ImageJobRequest{Size: "16:9", Resolution: "1k"}, "supergpt", "")
	assert.NoError(t, err)
	_, _, err = ValidateImageJobResult(imageJobPNG(t, 1024, 1024), model.ImageJobRequest{Size: "16:9", Resolution: "1k"}, "supergpt", "")
	assert.Error(t, err)
	_, _, err = ValidateImageJobResult(imageJobPNG(t, 1536, 864), model.ImageJobRequest{Size: "16:9", Resolution: "2k"}, "supergpt", "")
	assert.Error(t, err)
}

func TestImageJobCapabilitiesKieVersionSupport(t *testing.T) {
	for _, tc := range []struct {
		name     string
		version  string
		wantMask bool
		want54   bool
	}{
		{name: "仅 Kie 2.6", version: "2.6", wantMask: true, want54: true},
		{name: "仅 Kie 2.5", version: "2.5", wantMask: false, want54: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, token, _ := imageJobServiceFixture(t, nil)
			currentImageJobService.Store(s)
			t.Cleanup(func() { currentImageJobService.Store(nil) })
			for _, table := range []any{&model.TokenModelChannel{}, &model.Ability{}, &model.Channel{}} {
				require.NoError(t, model.DB.Where("1 = 1").Delete(table).Error)
			}
			name := "twork-image-sunburst-async"
			ch := model.Channel{
				Id:      40,
				Status:  common.ChannelStatusEnabled,
				Key:     "private-adapter-key",
				BaseURL: common.GetPointer("http://adapter.example/kie"),
				Group:   "default",
				Models:  name,
				Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"kie","twork_image_family":"sunburst","twork_image_version":"` + tc.version + `"}`),
			}
			require.NoError(t, model.DB.Create(&ch).Error)
			require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: name, ChannelId: ch.Id, Enabled: true}).Error)
			require.NoError(t, model.DB.Create(&model.TokenModelChannel{TokenId: token.Id, ModelId: name, ChannelId: ch.Id}).Error)

			caps := ImageJobCapabilities(context.Background(), token.Id)
			assert.Equal(t, true, caps["async"])
			supports := caps["supports"].(map[string]bool)
			assert.Equal(t, tc.wantMask, supports["mask"])
			sizes := caps["sizes"].([]string)
			if tc.want54 {
				assert.Contains(t, sizes, "5:4")
			} else {
				assert.NotContains(t, sizes, "5:4")
			}
		})
	}
}

func TestImageJobCapabilitiesNanoBanana3Union(t *testing.T) {
	seed := func(t *testing.T, tokenID int, channels []model.Channel) {
		t.Helper()
		for _, table := range []any{&model.TokenModelChannel{}, &model.Ability{}, &model.Channel{}} {
			require.NoError(t, model.DB.Where("1 = 1").Delete(table).Error)
		}
		for _, ch := range channels {
			require.NoError(t, model.DB.Create(&ch).Error)
			require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: ch.Models, ChannelId: ch.Id, Enabled: true}).Error)
			require.NoError(t, model.DB.Create(&model.TokenModelChannel{TokenId: tokenID, ModelId: ch.Models, ChannelId: ch.Id}).Error)
		}
	}

	const modelName = "twork-image-sunburst-async"
	nb3Kie := model.Channel{
		Id: 51, Status: common.ChannelStatusEnabled, Key: "k", BaseURL: common.GetPointer("http://adapter.example/kie"),
		Group: "default", Models: modelName,
		Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"kie","twork_image_family":"sunburst","twork_image_version":"nano-banana-3"}`),
	}
	nb3APIMart := model.Channel{
		Id: 52, Status: common.ChannelStatusEnabled, Key: "k", BaseURL: common.GetPointer("http://adapter.example/apimart"),
		Group: "default", Models: modelName,
		Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"apimart","twork_image_family":"sunburst","twork_image_version":"nano-banana-3"}`),
	}
	gpt26APIMart := model.Channel{
		Id: 53, Status: common.ChannelStatusEnabled, Key: "k", BaseURL: common.GetPointer("http://adapter.example/apimart"),
		Group: "default", Models: modelName,
		Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"apimart","twork_image_family":"sunburst","twork_image_version":"2.6"}`),
	}

	t.Run("仅 Nano Banana 3 渠道不上报蒙版与非 nb3 比例", func(t *testing.T) {
		for _, ch := range []model.Channel{nb3Kie, nb3APIMart} {
			s, token, _ := imageJobServiceFixture(t, nil)
			currentImageJobService.Store(s)
			t.Cleanup(func() { currentImageJobService.Store(nil) })
			seed(t, token.Id, []model.Channel{ch})

			caps := ImageJobCapabilities(context.Background(), token.Id)
			assert.Equal(t, true, caps["async"])
			assert.Equal(t, []string{"1k", "2k", "4k"}, caps["resolutions"])
			supports := caps["supports"].(map[string]bool)
			assert.True(t, supports["edit"])
			assert.False(t, supports["mask"])
			sizes := caps["sizes"].([]string)
			assert.Contains(t, sizes, "5:4")
			assert.Contains(t, sizes, "4:5")
			assert.NotContains(t, sizes, "2:1")
			assert.NotContains(t, sizes, "1:2")
			assert.NotContains(t, sizes, "9:21")
		}
	})

	t.Run("Nano Banana 3 与 GPT 2.6 共存按并集上报", func(t *testing.T) {
		s, token, _ := imageJobServiceFixture(t, nil)
		currentImageJobService.Store(s)
		t.Cleanup(func() { currentImageJobService.Store(nil) })
		seed(t, token.Id, []model.Channel{nb3Kie, nb3APIMart, gpt26APIMart})

		caps := ImageJobCapabilities(context.Background(), token.Id)
		assert.Equal(t, true, caps["async"])
		assert.Equal(t, []string{"1k", "2k", "4k"}, caps["resolutions"])
		supports := caps["supports"].(map[string]bool)
		assert.True(t, supports["edit"])
		assert.True(t, supports["mask"])
		assert.True(t, supports["transparent"])
		assert.Equal(t, model.ImageJobSizes, caps["sizes"])
	})
}

func TestImageJobNanoBanana3ResultValidation(t *testing.T) {
	png1k := imageJobPNG(t, 1344, 756)
	req1k := model.ImageJobRequest{Size: "16:9", Resolution: "1k"}

	actual, format, err := ValidateImageJobResult(png1k, req1k, "apimart", "nano-banana-3")
	require.NoError(t, err)
	assert.Equal(t, "1344x756", actual)
	assert.Equal(t, "png", format)

	_, _, err = ValidateImageJobResult(png1k, req1k, "apimart", "2.6")
	assert.EqualError(t, err, "image_resolution_mismatch")

	actual, _, err = ValidateImageJobResult(imageJobPNG(t, 2720, 1530), model.ImageJobRequest{Size: "16:9", Resolution: "2k"}, "apimart", "nano-banana-3")
	require.NoError(t, err)
	assert.Equal(t, "2720x1530", actual)

	actual, _, err = ValidateImageJobResult(imageJobPNG(t, 4096, 4096), model.ImageJobRequest{Size: "1:1", Resolution: "4k"}, "apimart", "nano-banana-3")
	require.NoError(t, err)
	assert.Equal(t, "4096x4096", actual)

	for _, provider := range []string{"apimart", "kie"} {
		_, _, err = ValidateImageJobResult(imageJobPNG(t, 1000, 1000), req1k, provider, "nano-banana-3")
		assert.EqualError(t, err, "image_resolution_mismatch", provider)
	}
}
