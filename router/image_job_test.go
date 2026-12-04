package router

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-contrib/sessions"
	"github.com/gin-contrib/sessions/cookie"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func imageJobHTTPFixture(t *testing.T, enabled bool) (*gin.Engine, *model.Token, *model.Token) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	oldDB, oldLog, oldRedis, oldBatch := model.DB, model.LOG_DB, common.RedisEnabled, common.BatchUpdateEnabled
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "image-http.sqlite")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	model.DB = db
	model.LOG_DB = db
	common.RedisEnabled = false
	common.BatchUpdateEnabled = false
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	require.NoError(t, db.AutoMigrate(&model.ImageJob{}, &model.ImageJobProjection{}, &model.ImageJobLogReceipt{}, &model.Token{}, &model.User{}, &model.Channel{}, &model.Ability{}, &model.TokenModelChannel{}, &model.ChannelModelDisabled{}, &model.Log{}))
	t.Cleanup(func() {
		model.DB = oldDB
		model.LOG_DB = oldLog
		common.RedisEnabled = oldRedis
		common.BatchUpdateEnabled = oldBatch
		require.NoError(t, sqlDB.Close())
	})
	require.NoError(t, db.Create(&model.User{Id: 1, Username: "images", Status: common.UserStatusEnabled, Group: "default", Quota: 3000000}).Error)
	a := &model.Token{Id: 2, UserId: 1, Key: "http-image-key-a", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 150000, Group: "default"}
	b := &model.Token{Id: 3, UserId: 1, Key: "http-image-key-b", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 150000, Group: "default"}
	require.NoError(t, db.Create(a).Error)
	require.NoError(t, db.Create(b).Error)
	ch := model.Channel{Id: 4, Status: common.ChannelStatusEnabled, Key: "private-key", BaseURL: common.GetPointer("http://127.0.0.1:1/kie"), Models: "twork-image-flare-async", Group: "default", Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"kie","twork_image_family":"flare"}`)}
	require.NoError(t, db.Create(&ch).Error)
	require.NoError(t, db.Create(&model.Ability{Group: "default", Model: ch.Models, ChannelId: ch.Id, Enabled: true}).Error)
	require.NoError(t, db.Create(&model.TokenModelChannel{TokenId: a.Id, ModelId: ch.Models, ChannelId: ch.Id}).Error)
	t.Setenv("TWORK_IMAGE_TASKS_ENABLED", "false")
	if enabled {
		t.Setenv("TWORK_IMAGE_TASKS_ENABLED", "true")
	}
	t.Setenv("TWORK_IMAGE_TASKS_DATA_DIR", t.TempDir())
	stop := service.StartImageJobWorker()
	t.Cleanup(stop)
	engine := gin.New()
	SetImageJobRouter(engine)
	return engine, a, b
}
func imageJobHTTP(t *testing.T, engine *gin.Engine, key, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	encoded, err := common.Marshal(body)
	require.NoError(t, err)
	r := httptest.NewRequest(method, path, bytes.NewReader(encoded))
	r.Header.Set("Authorization", "Bearer sk-"+key)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, r)
	return w
}

func TestImageJobHTTPDisabledOnlyDisablesNewRoutes(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, false)
	w := imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks/capabilities", nil)
	require.Equal(t, 200, w.Code)
	assert.JSONEq(t, `{"async":false,"protocol_version":1,"prices_cents":{"1k":30,"2k":40,"4k":80},"resolutions":[],"sizes":[],"supports":{"edit":false,"mask":false,"transparent":false},"max_reference_images":16}`, w.Body.String())
	w = imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", map[string]any{"prompt": "cup"})
	assert.Equal(t, 503, w.Code)
}

func TestImageJobHTTPTokenBoundaryExhaustedReadAndCreateReplay(t *testing.T) {
	engine, a, b := imageJobHTTPFixture(t, true)
	request := map[string]any{"client_request_id": "create-1", "client_session_id": "session-1", "prompt": "蓝色杯子"}
	w := imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", request)
	require.Equal(t, 202, w.Code, w.Body.String())
	var job model.ImageJobView
	require.NoError(t, common.Unmarshal(w.Body.Bytes(), &job))
	assert.Equal(t, 30, job.PriceCents)
	require.NotEmpty(t, job.ID)
	require.NoError(t, model.DB.Model(&model.Token{}).Where("id = ?", a.Id).Update("status", common.TokenStatusExhausted).Error)
	w = imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", request)
	assert.Equal(t, 202, w.Code, w.Body.String())
	w = imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks/"+job.ID, nil)
	assert.Equal(t, 200, w.Code)
	w = imageJobHTTP(t, engine, b.Key, "GET", "/v1/image-tasks/"+job.ID, nil)
	assert.Equal(t, 404, w.Code)
	w = imageJobHTTP(t, engine, b.Key, "GET", "/v1/image-tasks/"+job.ID+"/result", nil)
	assert.Equal(t, 404, w.Code)
	w = imageJobHTTP(t, engine, b.Key, "GET", "/v1/image-tasks?client_session_id=session-1", nil)
	assert.JSONEq(t, `{"items":[]}`, w.Body.String())
	w = imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks?client_session_id=another", nil)
	assert.JSONEq(t, `{"items":[]}`, w.Body.String())
	request["prompt"] = "别的图"
	w = imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", request)
	assert.Equal(t, 409, w.Code)
	for _, status := range []int{common.TokenStatusDisabled, common.TokenStatusExpired} {
		require.NoError(t, model.DB.Model(&model.Token{}).Where("id = ?", a.Id).Update("status", status).Error)
		w = imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks/"+job.ID, nil)
		assert.Equal(t, 401, w.Code)
	}
	require.NoError(t, model.DB.Model(&model.Token{}).Where("id = ?", a.Id).Updates(map[string]any{"status": common.TokenStatusEnabled, "expired_time": time.Now().Unix() - 1}).Error)
	w = imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks/"+job.ID, nil)
	assert.Equal(t, 401, w.Code)
	_, err := model.GetImageJob(context.Background(), a.Id, job.ID)
	require.NoError(t, err)
}

func TestImageJobHTTPRejectsClientPriceModelCountAndUnknownFields(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, true)
	for _, field := range []string{"n", "model", "channel_id", "price_cents", "callback_url", "background_extra"} {
		request := map[string]any{"client_request_id": "invalid", "client_session_id": "s", "prompt": "杯子", field: 1}
		w := imageJobHTTP(t, engine, a.Key, http.MethodPost, "/v1/image-tasks", request)
		assert.Equal(t, 400, w.Code, field)
	}
	w := imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks/capabilities", nil)
	require.Equal(t, 200, w.Code)
	var cap map[string]any
	require.NoError(t, common.Unmarshal(w.Body.Bytes(), &cap))
	assert.Equal(t, true, cap["async"])
	assert.Equal(t, []any{"1k", "2k", "4k"}, cap["resolutions"])
	assert.Equal(t, false, cap["supports"].(map[string]any)["mask"])
	var count int64
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Count(&count).Error)
	assert.Zero(t, count)
}

func TestImageJobClosingCreationKeepsExistingTasksAndIdempotentReplay(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, true)
	request := map[string]any{"client_request_id": "before-pause", "client_session_id": "s", "prompt": "杯子"}
	w := imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", request)
	require.Equal(t, 202, w.Code)
	var job model.ImageJobView
	require.NoError(t, common.Unmarshal(w.Body.Bytes(), &job))
	t.Setenv("TWORK_IMAGE_TASKS_ENABLED", "false")
	w = imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks/"+job.ID, nil)
	assert.Equal(t, 200, w.Code)
	w = imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", request)
	assert.Equal(t, 202, w.Code)
	request["client_request_id"] = "after-pause"
	w = imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", request)
	assert.Equal(t, 503, w.Code)
	w = imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks/capabilities", nil)
	require.Equal(t, 200, w.Code)
	var cap map[string]any
	require.NoError(t, common.Unmarshal(w.Body.Bytes(), &cap))
	assert.Equal(t, false, cap["async"])
}

func TestImageJobReplayOnlyHeaderCannotCreateButCanRecoverExisting(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, true)
	request := map[string]any{"client_request_id": "replay-only", "client_session_id": "s", "prompt": "杯子"}
	encoded, err := common.Marshal(request)
	require.NoError(t, err)
	replay := func() *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/v1/image-tasks", bytes.NewReader(encoded))
		r.Header.Set("Authorization", "Bearer sk-"+a.Key)
		r.Header.Set("X-Twork-Image-Replay-Only", "true")
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, r)
		return w
	}
	assert.Equal(t, 503, replay().Code)
	w := imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", request)
	require.Equal(t, 202, w.Code)
	assert.Equal(t, 202, replay().Code)
	var count int64
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Count(&count).Error)
	assert.Equal(t, int64(1), count)
}

func TestImageJobAccountingPrepareRemainsAvailableWithCreationPaused(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, true)
	t.Setenv("TWORK_IMAGE_TASKS_ENABLED", "false")
	for i := 0; i < 2; i++ {
		w := imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks/accounting/prepare", nil)
		require.Equal(t, 200, w.Code, w.Body.String())
		assert.JSONEq(t, `{"prepared":true}`, w.Body.String())
	}
	var jobs int64
	require.NoError(t, model.DB.Model(&model.ImageJob{}).Count(&jobs).Error)
	assert.Zero(t, jobs)
	var token model.Token
	require.NoError(t, model.DB.First(&token, a.Id).Error)
	assert.Equal(t, 150000, token.RemainQuota)
	require.NoError(t, model.DB.Model(&model.Token{}).Where("id = ?", a.Id).Update("status", common.TokenStatusDisabled).Error)
	w := imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks/accounting/prepare", nil)
	assert.Equal(t, 401, w.Code)
}

func TestImageJobListHonorsRequestedLimitAndCursor(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, true)
	require.NoError(t, model.DB.Model(&model.Token{}).Where("id = ?", a.Id).Update("remain_quota", 1000000).Error)
	for _, id := range []string{"page-a", "page-b", "page-c"} {
		response := imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", map[string]any{"client_request_id": id, "client_session_id": "s", "prompt": "杯子"})
		require.Equal(t, 202, response.Code)
	}
	seen := map[string]bool{}
	cursor := ""
	for index := 0; index < 3; index++ {
		response := imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks?limit=1&cursor="+cursor, nil)
		require.Equal(t, 200, response.Code)
		var page struct {
			Items []model.ImageJobView `json:"items"`
			Next  string               `json:"next_cursor"`
		}
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &page))
		require.Len(t, page.Items, 1)
		assert.False(t, seen[page.Items[0].ID])
		seen[page.Items[0].ID] = true
		cursor = page.Next
		if index < 2 {
			require.NotEmpty(t, cursor)
		} else {
			assert.Empty(t, cursor)
		}
	}
	for _, limit := range []string{"0", "101", "abc"} {
		response := imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks?limit="+limit, nil)
		assert.Equal(t, 400, response.Code)
	}
}

func TestImageJobHTTPPersistsUsageThroughSettlementAndReplay(t *testing.T) {
	const turn = "0123456789abcdef0123456789abcdef"
	const session = "fedcba9876543210fedcba9876543210"
	for _, tc := range []struct{ name, turn, session, aux, wantTurn, wantSession, wantAux string }{
		{"reply", turn, session, "title", turn, session, ""},
		{"auxiliary", "", session, "avatar", "", session, "avatar"},
		{"invalid", "invalid", "invalid", "invalid", "", "", ""},
		{"legacy", "", "", "", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine, token, _ := imageJobHTTPFixture(t, true)
			body, err := common.Marshal(map[string]string{"client_request_id": "usage-test", "client_session_id": "original-session", "prompt": "cup"})
			require.NoError(t, err)
			request := httptest.NewRequest("POST", "/v1/image-tasks", bytes.NewReader(body))
			request.Header.Set("Authorization", "Bearer sk-"+token.Key)
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("X-Twork-Turn", tc.turn)
			request.Header.Set("X-Twork-Session", tc.session)
			request.Header.Set("X-Twork-Aux", tc.aux)
			w := httptest.NewRecorder()
			engine.ServeHTTP(w, request)
			require.Equal(t, 202, w.Code, w.Body.String())
			var view model.ImageJobView
			require.NoError(t, common.Unmarshal(w.Body.Bytes(), &view))
			// Replaying with different attribution must neither re-charge nor reassign the original task.
			replay := httptest.NewRequest("POST", "/v1/image-tasks", bytes.NewReader(body))
			replay.Header = request.Header.Clone()
			replay.Header.Set("X-Twork-Turn", session)
			replay.Header.Set("X-Twork-Session", turn)
			w = httptest.NewRecorder()
			engine.ServeHTTP(w, replay)
			require.Equal(t, 202, w.Code, w.Body.String())
			job, err := model.GetImageJob(context.Background(), token.Id, view.ID)
			require.NoError(t, err)
			assert.Equal(t, "original-session", job.ClientSessionID)
			require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"status": "settling", "channel_id": 4, "result_hash": "digest", "actual_size": "1024x1024", "output_format": "png", "bytes": 123}).Error)
			require.NoError(t, model.SettleImageJob(context.Background(), job.ID, true, ""))
			require.NoError(t, model.ProjectImageJobLogs(context.Background()))
			require.NoError(t, model.ProjectImageJobLogs(context.Background()))
			var logs []model.Log
			require.NoError(t, model.LOG_DB.Where("type = ?", model.LogTypeConsume).Find(&logs).Error)
			require.Len(t, logs, 1)
			assert.Equal(t, 150000, logs[0].Quota)
			assert.Equal(t, tc.wantTurn, logs[0].TworkTurn)
			var other map[string]any
			require.NoError(t, common.UnmarshalJsonStr(logs[0].Other, &other))
			if tc.wantSession != "" {
				assert.Equal(t, tc.wantSession, other["twork_session"])
			} else {
				assert.NotContains(t, other, "twork_session")
			}
			if tc.wantAux != "" {
				assert.Equal(t, tc.wantAux, other["twork_aux"])
			} else {
				assert.NotContains(t, other, "twork_aux")
			}
			require.NoError(t, model.DB.First(token, token.Id).Error)
			assert.Zero(t, token.RemainQuota)
			assert.Equal(t, 150000, token.UsedQuota)
		})
	}
}

func canvasImageChannel(t *testing.T) {
	t.Helper()
	setting := `{"twork_runtime":"image_model","twork_image_model":{"display_name":"GPT Image 2.6 Flare","prices_cents":{"1k":10},"sizes":["1:1"],"max_references":0}}`
	ch := model.Channel{Id: 40, Status: common.ChannelStatusEnabled, Key: "k", BaseURL: common.GetPointer("http://127.0.0.1:1/supergpt"), Models: "twork-canvas-gpt-image-2.6-flare", Group: "default", Setting: &setting}
	require.NoError(t, model.DB.Create(&ch).Error)
	require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: ch.Models, ChannelId: ch.Id, Enabled: true}).Error)
}

func TestCanvasImageRoutesStayClosedByDefault(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, true)
	canvasImageChannel(t)
	request := map[string]any{"client_request_id": "c", "client_session_id": "s", "prompt": "cup", "model": "gpt-image-2.6-flare"}
	assert.Equal(t, 503, imageJobHTTP(t, engine, a.Key, "POST", "/v1/canvas-image-tasks", request).Code)
	assert.Equal(t, 503, imageJobHTTP(t, engine, a.Key, "GET", "/v1/canvas-image-tasks/models", nil).Code)
}

func TestLegacyImageRouteRejectsModelField(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, true)
	canvasImageChannel(t)
	t.Setenv("TWORK_CANVAS_IMAGE_TASKS_ENABLED", "true")
	request := map[string]any{"client_request_id": "legacy", "client_session_id": "s", "prompt": "cup", "model": "gpt-image-2.6-flare"}
	assert.Equal(t, 400, imageJobHTTP(t, engine, a.Key, "POST", "/v1/image-tasks", request).Code)
}

func TestCanvasImageRouteRequiresModelAndReportsOwnPrice(t *testing.T) {
	engine, a, _ := imageJobHTTPFixture(t, true)
	canvasImageChannel(t)
	t.Setenv("TWORK_CANVAS_IMAGE_TASKS_ENABLED", "true")
	missing := map[string]any{"client_request_id": "m", "client_session_id": "s", "prompt": "cup"}
	assert.Equal(t, 400, imageJobHTTP(t, engine, a.Key, "POST", "/v1/canvas-image-tasks", missing).Code)
	request := map[string]any{"client_request_id": "c", "client_session_id": "s", "prompt": "cup", "model": "gpt-image-2.6-flare"}
	w := imageJobHTTP(t, engine, a.Key, "POST", "/v1/canvas-image-tasks", request)
	require.Equal(t, 202, w.Code, w.Body.String())
	var job model.ImageCanvasJobView
	require.NoError(t, common.Unmarshal(w.Body.Bytes(), &job))
	assert.Equal(t, 10, job.PriceCents)
	assert.Equal(t, "gpt-image-2.6-flare", job.Model)
	assert.NotContains(t, w.Body.String(), "model_family")
	w = imageJobHTTP(t, engine, a.Key, "GET", "/v1/image-tasks", nil)
	require.Equal(t, 200, w.Code)
	assert.NotContains(t, w.Body.String(), job.ID)
	assert.Equal(t, 200, imageJobHTTP(t, engine, a.Key, "GET", "/v1/canvas-image-tasks/"+job.ID, nil).Code)
	w = imageJobHTTP(t, engine, a.Key, "GET", "/v1/canvas-image-tasks/models", nil)
	require.Equal(t, 200, w.Code)
	assert.Contains(t, w.Body.String(), "GPT Image 2.6 Flare")
	assert.NotContains(t, w.Body.String(), "supergpt")
}

func TestImageJobStuckReviewAndRefundRequireRoot(t *testing.T) {
	_, token, _ := imageJobHTTPFixture(t, false)
	require.NoError(t, model.DB.Model(&model.Token{}).Where("id = ?", token.Id).Update("remain_quota", 300000).Error)
	ctx := context.Background()
	create := func(requestID string, age int64) string {
		job, _, err := model.CreateImageJob(ctx, token.Id, model.ImageJobRequest{ClientRequestID: requestID, ClientSessionID: "s", Prompt: "杯子"})
		require.NoError(t, err)
		require.NoError(t, model.DB.Model(&model.ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"status": "unknown", "created_at": time.Now().Unix() - age}).Error)
		return job.ID
	}
	stuck := create("stuck", model.ImageJobReviewAfterSeconds+60)
	fresh := create("fresh", 60)
	for id, role := range map[int]int{100: common.RoleRootUser, 101: common.RoleAdminUser} {
		user := model.User{Id: id, Username: fmt.Sprintf("operator-%d", id), AffCode: fmt.Sprintf("op%d", id), Role: role, Status: common.UserStatusEnabled, Group: "default"}
		user.SetAccessToken(fmt.Sprintf("operator-access-%d", id))
		require.NoError(t, model.DB.Create(&user).Error)
	}
	engine := gin.New()
	engine.Use(sessions.Sessions("session", cookie.NewStore([]byte("image-job-test"))))
	registerImageJobAdminRoutes(engine.Group("/api"))
	call := func(operator int, method, path string, body any) string {
		encoded, err := common.Marshal(body)
		require.NoError(t, err)
		r := httptest.NewRequest(method, path, bytes.NewReader(encoded))
		r.Header.Set("Authorization", fmt.Sprintf("operator-access-%d", operator))
		r.Header.Set("New-Api-User", strconv.Itoa(operator))
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, r)
		return w.Body.String()
	}
	refund := func(operator int, id, reason string) string {
		return call(operator, http.MethodPost, "/api/image-job/"+id+"/refund", map[string]any{"reason": reason})
	}

	assert.Contains(t, call(101, http.MethodGet, "/api/image-job/stuck", nil), `"success":false`)
	assert.Contains(t, refund(101, stuck, "上游未出图"), `"success":false`)
	list := call(100, http.MethodGet, "/api/image-job/stuck", nil)
	assert.Contains(t, list, stuck)
	assert.NotContains(t, list, fresh)
	assert.Contains(t, list, `"reserved_quota":150000`)
	assert.Contains(t, refund(100, stuck, "  "), `"success":false`)
	assert.Contains(t, refund(100, fresh, "上游未出图"), `"success":false`)
	assert.Contains(t, refund(100, stuck, "上游未出图"), `"refunded_quota":150000`)
	assert.Contains(t, refund(100, stuck, "重复点击"), "已经结束")

	require.NoError(t, model.DB.First(token, token.Id).Error)
	assert.Equal(t, 150000, token.RemainQuota)
	// 三次被拒绝的退款由鉴权链路异步记兜底审计，等它们落盘再收尾。
	require.Eventually(t, func() bool {
		var count int64
		model.LOG_DB.Model(&model.Log{}).Where("type = ?", model.LogTypeManage).Count(&count)
		return count == 4
	}, 5*time.Second, 10*time.Millisecond)
	var logs []model.Log
	require.NoError(t, model.LOG_DB.Where("type = ? AND other LIKE ?", model.LogTypeManage, "%image_job.refund%").Find(&logs).Error)
	require.Len(t, logs, 1)
	assert.Equal(t, 100, logs[0].UserId)
	assert.Contains(t, logs[0].Other, stuck)
	assert.Contains(t, logs[0].Other, "上游未出图")
}

func TestImageJobAdminRoutesRegisterWithoutConflict(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	require.NotPanics(t, func() { SetApiRouter(engine) })
	routes := []string{}
	for _, route := range engine.Routes() {
		routes = append(routes, route.Method+" "+route.Path)
	}
	assert.Contains(t, routes, "GET /api/image-job/stuck")
	assert.Contains(t, routes, "POST /api/image-job/:id/refund")
}
