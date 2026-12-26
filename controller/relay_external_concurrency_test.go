package controller

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExternalResponsesConcurrentBillingAndFollowUp(t *testing.T) {
	const (
		parallel = 4
		reserve  = 179_200 // 只估算输出上限，128000 × 40 × 0.5 × 0.07
		charge   = 56      // (100 × 8 + 20 × 40) × 0.5 × 0.07
		wallet   = 100_000_000
	)
	for _, tc := range []struct {
		name              string
		balance, admitted int
		separateSessions  bool
	}{
		{"同一会话并发", 2_905_000, parallel, false},
		{"不同会话共用密钥", 2_905_000, parallel, true},
		{"只够一次预扣时不透支", reserve + charge, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnvWithCount(t, "gpt-6.3-astra", 1, 0, 1, false)
			t.Setenv("LOG_SQL_DSN", "")
			require.NoError(t, model.InitLogDB())
			require.NoError(t, model.DB.AutoMigrate(&model.Token{}, &model.TokenModelChannel{}, &model.Log{}))
			oldBatch, oldCount := common.BatchUpdateEnabled, constant.CountToken
			common.BatchUpdateEnabled, constant.CountToken = false, false
			t.Cleanup(func() { common.BatchUpdateEnabled, constant.CountToken = oldBatch, oldCount })
			common.LogConsumeEnabled = true
			user := model.User{
				Username: "external", Group: "default", Quota: wallet, Status: common.UserStatusEnabled,
				Setting: `{"billing_preference":"wallet_only"}`,
			}
			require.NoError(t, model.DB.Create(&user).Error)
			token := model.Token{
				UserId: user.Id, Name: "twork_1", Key: "externaltest", RemainQuota: tc.balance,
				Status: common.TokenStatusEnabled, ExpiredTime: -1,
			}
			require.NoError(t, model.DB.Create(&token).Error)
			require.NoError(t, model.DB.Model(env.channels[0]).Updates(map[string]any{
				"setting": `{"twork_runtime":"omp","twork_wire_api":"responses","twork_omp_compatibility":"openai"}`,
				"ratio":   0.07,
			}).Error)
			require.NoError(t, model.DB.Create(&model.TokenModelChannel{TokenId: token.Id, ModelId: env.modelName, ChannelId: env.channels[0].Id}).Error)
			model.InitChannelCache()
			withTieredBillingConfig(t, map[string]string{env.modelName: "tiered_expr"}, map[string]string{env.modelName: `tier("standard",p*8+c*40)`})

			// 让已获准的请求在上游等待，防止第一笔提前结算、退款，掩盖并发预扣问题。
			arrived := make(chan struct{}, parallel+1)
			release := make(chan struct{})
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				arrived <- struct{}{}
				<-release
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"ok","object":"response","status":"completed","output":[],"usage":{"input_tokens":100,"output_tokens":20,"total_tokens":120}}`)
			})
			router := gin.New()
			router.Use(middleware.RequestId(), middleware.TokenAuth(), middleware.Distribute())
			router.POST("/v1/responses", func(c *gin.Context) { Relay(c, types.RelayFormatOpenAIResponses) })
			send := func(session int) *httptest.ResponseRecorder {
				body := fmt.Sprintf(`{"model":%q,"input":"hello","prompt_cache_key":"session-%d","max_output_tokens":128000}`, env.modelName, session)
				req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
				req.Header.Set("Authorization", "Bearer sk-"+token.Key)
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				return w
			}
			replies := make(chan *httptest.ResponseRecorder, parallel)
			var wg sync.WaitGroup
			unblock := sync.OnceFunc(func() {
				close(release)
				wg.Wait()
			})
			defer unblock()
			for i := range parallel {
				session := 0
				if tc.separateSessions {
					session = i
				}
				wg.Go(func() { replies <- send(session) })
			}
			admitted := 0
			timeout := time.After(5 * time.Second)
			for range parallel {
				select {
				case <-arrived:
					admitted++
				case got := <-replies:
					require.Equal(t, http.StatusForbidden, got.Code, got.Body.String())
					assert.Contains(t, got.Body.String(), "pre_consume_token_quota_failed")
				case <-timeout:
					t.Fatal("并发请求未能同时进入上游")
				}
			}
			require.Equal(t, tc.admitted, admitted)
			var pending model.Token
			require.NoError(t, model.DB.First(&pending, token.Id).Error)
			assert.Equal(t, tc.balance-admitted*reserve, pending.RemainQuota)
			var pendingUser model.User
			require.NoError(t, model.DB.First(&pendingUser, user.Id).Error)
			assert.Equal(t, wallet-admitted*reserve, pendingUser.Quota)
			unblock()
			for range admitted {
				got := <-replies
				require.Equal(t, http.StatusOK, got.Code, got.Body.String())
			}
			// 上一次成功写入的会话绑定必须仍能用于下一轮外部调用。
			next := send(0)
			require.Equal(t, http.StatusOK, next.Code, next.Body.String())

			var logs []model.Log
			require.NoError(t, model.LOG_DB.Where("token_id = ? AND type = ?", token.Id, model.LogTypeConsume).Find(&logs).Error)
			require.Len(t, logs, admitted+1)
			for _, entry := range logs {
				assert.Equal(t, charge, entry.Quota)
			}
			require.NoError(t, model.DB.First(&token, token.Id).Error)
			require.NoError(t, model.DB.First(&user, user.Id).Error)
			assert.Equal(t, tc.balance-(admitted+1)*charge, token.RemainQuota)
			assert.Equal(t, wallet-(admitted+1)*charge, user.Quota)
		})
	}
}
