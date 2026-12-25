package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/bytedance/gopkg/util/gopool"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func enableBreakLogsForTest(t *testing.T) {
	t.Helper()
	require.NoError(t, model.DB.AutoMigrate(&model.Log{}))
	origConsume := common.LogConsumeEnabled
	origError := constant.ErrorLogEnabled
	common.LogConsumeEnabled = true
	constant.ErrorLogEnabled = true
	t.Cleanup(func() {
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)
		common.LogConsumeEnabled = origConsume
		constant.ErrorLogEnabled = origError
	})
}

func latestPersistedBreakLogSoftCooldown(t *testing.T, proto, modelName string) map[string]interface{} {
	t.Helper()
	require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)
	logType := model.LogTypeError
	if proto == "chat" {
		logType = model.LogTypeConsume
	}
	var row model.Log
	require.NoError(t, model.LOG_DB.Where("type = ? AND model_name = ?", logType, modelName).Order("id desc").First(&row).Error)
	var other map[string]interface{}
	require.NoError(t, common.UnmarshalJsonStr(row.Other, &other))
	adminInfo, ok := other["admin_info"].(map[string]interface{})
	require.True(t, ok, "协议 %s 断流日志应含 admin_info", proto)
	sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
	require.True(t, ok, "协议 %s 断流日志应含 admin_info.soft_cooldown", proto)
	return sc
}

// 1. 断一次：绑定不动，下一轮仍走主渠道，日志 stream_break_action="stay"、affinity_cleared=false；别的对话不受影响。
// 本用例在旧代码（1cea2a03a）上必须失败。
func TestStreamBreakFirstBreakStaysOnPrimary(t *testing.T) {
	type caseSpec struct {
		name     string
		proto    streamBreakProtocol
		useRedis bool
	}
	protos := streamBreakProtocols()
	cases := []caseSpec{
		{name: "responses_redis", proto: protos[1], useRedis: true},
		{name: "claude_redis", proto: protos[2], useRedis: true},
		{name: "chat_redis", proto: protos[0], useRedis: true},
		{name: "chat_memory", proto: protos[0], useRedis: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "sb-first-stay-"+tc.name, 2, 5, false)
			enableBreakLogsForTest(t)
			if tc.proto.setup != nil {
				tc.proto.setup(env)
			}
			var affinityKey string
			var findAffinityKey func() (string, bool)
			if tc.useRedis {
				mr, _ := useMiniRedisForCooldownPolicyTest(t)
				findAffinityKey = func() (string, bool) {
					for _, k := range mr.Keys() {
						if strings.HasPrefix(k, "new-api:channel_affinity:v1:") && strings.Contains(k, "conv-stay") {
							v, err := mr.Get(k)
							if err == nil {
								affinityKey = k
								return v, true
							}
						}
					}
					return "", false
				}
			}

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "备用渠道回复") })

			// 预热同对话与另一对话的主渠道粘性。
			require.Equal(t, http.StatusOK, tc.proto.send(env, context.Background(), "conv-stay", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			require.Equal(t, http.StatusOK, tc.proto.send(env, context.Background(), "conv-other", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			if findAffinityKey != nil {
				val, ok := findAffinityKey()
				require.True(t, ok, "应已写入 conv-stay 亲和绑定")
				assert.Equal(t, fmt.Sprint(env.channels[0].Id), val)
			}

			// 首次已写出内容后偶发断流。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeBroken(w) })
			wBreak := tc.proto.send(env, context.Background(), "conv-stay", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			assert.Contains(t, wBreak.Body.String(), "写了一半")

			// 绑定不动（仍是原主渠道正整数 ID，未写成负值避让，也未删除）。
			if findAffinityKey != nil {
				val, ok := findAffinityKey()
				require.True(t, ok, "首断后亲和键 %s 不得删除", affinityKey)
				assert.Equal(t, fmt.Sprint(env.channels[0].Id), val, "首断后亲和绑定值不得改为避让标记")
			}

			// 核对本次断流上下文与真实落库日志：stay、affinity_cleared=false、无 since_last。
			adminInfo, _ := env.lastLogSnapshot()
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, "stay", sc["stream_break_action"])
			assert.Equal(t, false, sc["affinity_cleared"])
			assert.NotContains(t, sc, "stream_break_since_last_seconds")
			assert.NotContains(t, sc, "avoided_channel_id")

			persistedSC := latestPersistedBreakLogSoftCooldown(t, tc.proto.name, env.modelName)
			assert.Equal(t, "stay", persistedSC["stream_break_action"])
			assert.Equal(t, false, persistedSC["affinity_cleared"])
			assert.Equal(t, true, persistedSC["stream_semantic_committed"])
			assert.NotContains(t, persistedSC, "stream_break_since_last_seconds")

			// 下一轮同一对话仍走主渠道，别的对话也仍走主渠道。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			wNext := tc.proto.send(env, context.Background(), "conv-stay", false)
			require.Equal(t, http.StatusOK, wNext.Code, wNext.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits(), "首断后同一对话下一轮必须留在主渠道")

			wOther := tc.proto.send(env, context.Background(), "conv-other", false)
			require.Equal(t, http.StatusOK, wOther.Code, wOther.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits(), "别的对话不受影响，仍走主渠道")
		})
	}
}

// 2. 10 分钟内连断两次（中间别对话成功抵消整渠道计数）：第二次后走备用，日志 switch + since_last + avoided_channel_id，
// 60 秒后回主；回主后窗口内再断，立刻又换。
func TestStreamBreakRepeatWithinWindowSwitchesReturnsAndReswitches(t *testing.T) {
	type caseSpec struct {
		name     string
		proto    streamBreakProtocol
		useRedis bool
	}
	protos := streamBreakProtocols()
	cases := []caseSpec{
		{name: "responses_redis", proto: protos[1], useRedis: true},
		{name: "claude_redis", proto: protos[2], useRedis: true},
		{name: "chat_redis", proto: protos[0], useRedis: true},
		{name: "responses_memory", proto: protos[1], useRedis: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "sb-repeat-"+tc.name, 2, 5, false)
			enableBreakLogsForTest(t)
			if tc.proto.setup != nil {
				tc.proto.setup(env)
			}
			if tc.useRedis {
				_, _ = useMiniRedisForCooldownPolicyTest(t)
			}

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "备用渠道回复") })

			require.Equal(t, http.StatusOK, tc.proto.send(env, context.Background(), "conv-rep", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			require.Equal(t, http.StatusOK, tc.proto.send(env, context.Background(), "conv-other", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// 第 1 次断流：留原渠道。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeBroken(w) })
			_ = tc.proto.send(env, context.Background(), "conv-rep", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			// 中间另一对话在主渠道成功一次，抵消整渠道失败计数。
			env.clock.Advance(2 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, tc.proto.send(env, context.Background(), "conv-other", false).Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			// 距首断 2 分钟内再断：触发 switch，日志含 stream_break_action="switch" 与 stream_break_since_last_seconds=120。
			env.clock.Advance(118 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeBroken(w) })
			_ = tc.proto.send(env, context.Background(), "conv-rep", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			adminInfo, _ := env.lastLogSnapshot()
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, "switch", sc["stream_break_action"])
			assert.Equal(t, 120, sc["stream_break_since_last_seconds"])
			assert.Equal(t, true, sc["affinity_cleared"])

			persistedSC := latestPersistedBreakLogSoftCooldown(t, tc.proto.name, env.modelName)
			assert.Equal(t, "switch", persistedSC["stream_break_action"])
			assert.Equal(t, float64(120), persistedSC["stream_break_since_last_seconds"])
			assert.Equal(t, true, persistedSC["affinity_cleared"])

			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "中间已有成功抵消，整渠道不得冷却")

			// 下一轮同一对话避让走备用，日志记 avoided_channel_id；别的对话仍走主渠道。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			wNext := tc.proto.send(env, context.Background(), "conv-rep", false)
			require.Equal(t, http.StatusOK, wNext.Code, wNext.Body.String())
			assert.Equal(t, []string{"backup"}, env.takeHits())
			nextAdmin, _ := env.lastLogSnapshot()
			nextSC, ok := nextAdmin["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, env.channels[0].Id, nextSC["avoided_channel_id"])

			wOther := tc.proto.send(env, context.Background(), "conv-other", false)
			require.Equal(t, http.StatusOK, wOther.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			// 60 秒后回到主渠道。
			env.clock.Advance(61 * time.Second)
			wBack := tc.proto.send(env, context.Background(), "conv-rep", false)
			require.Equal(t, http.StatusOK, wBack.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "60 秒降级到期后应回到主渠道")

			// 回主后仍在 10 分钟窗口内再断（距第 2 次断流约 2 分钟）：立刻又换备用。
			env.clock.Advance(59 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeBroken(w) })
			_ = tc.proto.send(env, context.Background(), "conv-rep", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			reAdmin, _ := env.lastLogSnapshot()
			reSC, ok := reAdmin["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, "switch", reSC["stream_break_action"])
			assert.Equal(t, 120, reSC["stream_break_since_last_seconds"])

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			wReswitch := tc.proto.send(env, context.Background(), "conv-rep", false)
			require.Equal(t, http.StatusOK, wReswitch.Code)
			assert.Equal(t, []string{"backup"}, env.takeHits(), "回主后窗口内再断应立刻再换备用")
		})
	}
}

// 3. 相隔超过 10 分钟再断：仍留原渠道。
func TestStreamBreakAfterTenMinutesStaysOnPrimary(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name+"_redis", func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "sb-after-10m-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			_, _ = useMiniRedisForCooldownPolicyTest(t)

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })
			require.Equal(t, http.StatusOK, tc.send(env, context.Background(), "conv-10m", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// 首断
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			_ = tc.send(env, context.Background(), "conv-10m", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			// 别对话成功抵消全局计数
			env.clock.Advance(2 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, tc.send(env, context.Background(), "conv-other", false).Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			// 超过 10 分钟再断：仍算首断，留原渠道。
			env.clock.Advance(service.StreamBreakRepeatWindow)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			_ = tc.send(env, context.Background(), "conv-10m", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			adminInfo, _ := env.lastLogSnapshot()
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, "stay", sc["stream_break_action"])
			assert.Equal(t, false, sc["affinity_cleared"])

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			wNext := tc.send(env, context.Background(), "conv-10m", false)
			require.Equal(t, http.StatusOK, wNext.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "超过 10 分钟再断应仍留原渠道")
		})
	}
}

// 4. 并行：同一对话两个请求同时在跑、先后断掉，只算一次；随后重试又断才换。
func TestStreamBreakParallelRequestsCountAsOneThenRetrySwitches(t *testing.T) {
	type caseSpec struct {
		name     string
		proto    streamBreakProtocol
		useRedis bool
	}
	protos := streamBreakProtocols()
	cases := []caseSpec{
		{name: "responses_redis", proto: protos[1], useRedis: true},
		{name: "claude_redis", proto: protos[2], useRedis: true},
		{name: "chat_redis", proto: protos[0], useRedis: true},
		{name: "chat_memory", proto: protos[0], useRedis: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "sb-parallel-"+tc.name, 2, 5, false)
			if tc.proto.setup != nil {
				tc.proto.setup(env)
			}
			if tc.useRedis {
				_, _ = useMiniRedisForCooldownPolicyTest(t)
			}

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "备用渠道回复") })
			require.Equal(t, http.StatusOK, tc.proto.send(env, context.Background(), "conv-par", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// 两个并行请求同时在主渠道运行、先后断流：先等 A 进入上游挂住，再发起 B，保证两者都在任一方断流前已开始。
			firstEntered := make(chan struct{})
			secondEntered := make(chan struct{})
			firstFinished := make(chan struct{})
			var entered atomic.Int32

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				if entered.Add(1) == 1 {
					close(firstEntered)
					<-secondEntered
					env.clock.Advance(500 * time.Millisecond)
					tc.proto.writeBroken(w)
					return
				}
				close(secondEntered)
				<-firstFinished
				env.clock.Advance(500 * time.Millisecond)
				tc.proto.writeBroken(w)
			})

			go func() {
				defer close(firstFinished)
				_ = tc.proto.send(env, context.Background(), "conv-par", true)
			}()
			<-firstEntered
			_ = tc.proto.send(env, context.Background(), "conv-par", true)
			<-firstFinished
			assert.Equal(t, []string{"primary", "primary"}, env.takeHits())

			// 并行两条先后断流只算一次：下一轮仍走主渠道（也用另一对话成功两次抵消全局计数 2）。
			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			wNext := tc.proto.send(env, context.Background(), "conv-par", false)
			require.Equal(t, http.StatusOK, wNext.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "并行两条先后断流只算一次，下一轮应仍走主渠道")
			require.Equal(t, http.StatusOK, tc.proto.send(env, context.Background(), "conv-other", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// 随后重试再断（attemptStart 严格大于上次断流时刻）：触发 switch，下一轮走备用。
			env.clock.Advance(5 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeBroken(w) })
			_ = tc.proto.send(env, context.Background(), "conv-par", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			adminInfo, _ := env.lastLogSnapshot()
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, "switch", sc["stream_break_action"])

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.proto.writeOK(w, "主渠道回复") })
			wSwitched := tc.proto.send(env, context.Background(), "conv-par", false)
			require.Equal(t, http.StatusOK, wSwitched.Code)
			assert.Equal(t, []string{"backup"}, env.takeHits(), "随后再断应换备用渠道")
		})
	}
}

// 5. 没有备用渠道（单渠道或备用冷却中）：连断两次后仍能用原渠道，绝不返回 503。
func TestStreamBreakNoBackupAfterTwoBreaksNeverReturns503(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name+"_single_channel_redis", func(t *testing.T) {
			env := newCooldownPolicyEnvWithCount(t, "sb-nobak-single-"+tc.name, 1, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			_, _ = useMiniRedisForCooldownPolicyTest(t)

			// 连续两次断流（中间别对话成功抵消全局计数）写入避让标记。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			_ = tc.send(env, context.Background(), "conv-solo", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道恢复") })
			require.Equal(t, http.StatusOK, tc.send(env, context.Background(), "conv-other", false).Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			_ = tc.send(env, context.Background(), "conv-solo", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			// 只有主渠道：下一轮必须放开避让照常用主渠道，不返回 503。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "单渠道兜底成功") })
			wNext := tc.send(env, context.Background(), "conv-solo", false)
			require.Equal(t, http.StatusOK, wNext.Code, wNext.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits())
			assert.Contains(t, wNext.Body.String(), "单渠道兜底成功")
		})

		t.Run(tc.name+"_backup_cooling_redis", func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "sb-nobak-cool-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			_, _ = useMiniRedisForCooldownPolicyTest(t)

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			_ = tc.send(env, context.Background(), "conv-coolbak", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, tc.send(env, context.Background(), "conv-other", false).Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			_ = tc.send(env, context.Background(), "conv-coolbak", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			// 备用进入冷却后，同一对话下一轮仍能放开避让用主渠道成功。
			service.RecordChannelSoftCooldown(nil, env.channels[1].Id, env.modelName, http.StatusTooManyRequests, "rate_limit_error")
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道兜底") })
			wNext := tc.send(env, context.Background(), "conv-coolbak", false)
			require.Equal(t, http.StatusOK, wNext.Code, wNext.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits())
			assert.Contains(t, wNext.Body.String(), "主渠道兜底")
		})
	}
}

// 6. 渠道整体坏：3 秒以上连续断且期间无成功仍停整个渠道；真 429 仍一次就停；且不走 stream_break 新逻辑。
func TestStreamBreakWholeChannelBrokenAndTrue429StillCool(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name+"_sustained_3s_redis", func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "sb-whole-bad-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			_, _ = useMiniRedisForCooldownPolicyTest(t)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用回复") })

			_ = tc.send(env, context.Background(), "conv-bad", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling)

			// 3 秒后期间无成功再断：冷却整个渠道，不输出 stream_break_action。
			env.clock.Advance(3 * time.Second)
			_ = tc.send(env, context.Background(), "conv-bad", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.True(t, cooling, "3 秒以上连续断且无成功必须停用整个渠道")

			adminInfo, _ := env.lastLogSnapshot()
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, true, sc["applied"])
			assert.NotContains(t, sc, "stream_break_action")

			// 别的对话也走备用。
			wOther := tc.send(env, context.Background(), "conv-other", false)
			require.Equal(t, http.StatusOK, wOther.Code)
			assert.Equal(t, []string{"backup"}, env.takeHits())
		})
	}

	t.Run("true_429_cools_immediately_no_stream_break_action", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "sb-true-429", 2, 5, false)
		_, _ = useMiniRedisForCooldownPolicyTest(t)
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
				`data: {"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"rate limit reached"}}`+"\n\n")
		})
		_ = env.sendChat("conv-429", true)
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.True(t, cooling, "真 429 仍须一次就停")
		adminInfo, _ := env.lastLogSnapshot()
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.NotContains(t, sc, "stream_break_action")
	})
}

type failStreamBreakScriptHook struct {
	enabled atomic.Bool
	hits    atomic.Int32
}

func (h *failStreamBreakScriptHook) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	if h.enabled.Load() && strings.EqualFold(cmd.Name(), "eval") {
		for _, arg := range cmd.Args() {
			if s, ok := arg.(string); ok && strings.Contains(s, "new-api:channel_stream_break:v1") {
				h.hits.Add(1)
				return ctx, errors.New("injected stream_break redis error")
			}
		}
	}
	return ctx, nil
}
func (h *failStreamBreakScriptHook) AfterProcess(context.Context, redis.Cmder) error { return nil }
func (h *failStreamBreakScriptHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (h *failStreamBreakScriptHook) AfterProcessPipeline(context.Context, []redis.Cmder) error {
	return nil
}

// 7. Redis 读断流记录出错退回现有避让（不设熔断、后续避让照常写入）；多实例共享 Redis 时第二个进程能看到第一次断。
func TestStreamBreakRedisErrorFallbackAndMultiInstance(t *testing.T) {
	t.Run("redis_error_falls_back_to_avoid", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "sb-redis-err-fallback", 2, 5, false)
		_, _ = useMiniRedisForCooldownPolicyTest(t)
		hook := &failStreamBreakScriptHook{}
		hook.enabled.Store(true)
		common.RDB.AddHook(hook)

		require.Equal(t, http.StatusOK, env.sendChat("conv-err", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
				"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
		})
		_ = env.sendChat("conv-err", true)
		assert.Equal(t, int32(1), hook.hits.Load())

		adminInfo, _ := env.lastLogSnapshot()
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, "switch", sc["stream_break_action"])
		assert.NotContains(t, sc, "stream_break_since_last_seconds", "出错退回不知道间隔，不输出秒数")
		assert.Equal(t, false, sc["cache_degraded"], "stream_break 缓存出错不应熔断后续避让写入")
		assert.Equal(t, true, sc["affinity_cleared"])

		// 下一轮应避让主渠道走备用。
		hook.enabled.Store(false)
		env.setPrimary(nil)
		env.takeHits()
		wNext := env.sendChat("conv-err", false)
		require.Equal(t, http.StatusOK, wNext.Code)
		assert.Equal(t, []string{"backup"}, env.takeHits(), "stream_break 出错时必须退回现有避让")
	})

	t.Run("multi_instance_shared_redis", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "sb-multi-inst", 2, 5, false)
		mr, _ := useMiniRedisForCooldownPolicyTest(t)

		require.Equal(t, http.StatusOK, env.sendChat("conv-mi", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		// 实例 1 发生首断
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
				"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
		})
		_ = env.sendChat("conv-mi", true)
		assert.Equal(t, []string{"primary"}, env.takeHits())

		// 模拟第二个进程：先等实例 1 异步统计协程退出，再切换独立 Redis 客户端并重置本地缓存单例。
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)
		rdb2 := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = rdb2.Close() })
		common.RDB = rdb2
		service.ResetSoftCooldownAndAffinityCachesForTest()

		env.clock.Advance(2 * time.Second)
		env.setPrimary(nil)
		require.Equal(t, http.StatusOK, env.sendChat("conv-other", false).Code)
		assert.Equal(t, []string{"primary"}, env.takeHits())

		// 实例 2 再次断流：应识别到实例 1 的首次断流，立即写避让。
		env.clock.Advance(3 * time.Second)
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
				"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
		})
		_ = env.sendChat("conv-mi", true)
		assert.Equal(t, []string{"primary"}, env.takeHits())
		adminInfo, _ := env.lastLogSnapshot()
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, "switch", sc["stream_break_action"])
		assert.Equal(t, 5, sc["stream_break_since_last_seconds"])

		env.setPrimary(nil)
		wNext := env.sendChat("conv-mi", false)
		require.Equal(t, http.StatusOK, wNext.Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
	})
}

// 8. 首字前失败行为不变：同请求立即换备用成功，且日志不出现 stream_break_action / stream_break_since_last_seconds。
func TestStreamBreakPreFirstByteFailureUnchanged(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name+"_redis", func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "sb-prefirst-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			_, _ = useMiniRedisForCooldownPolicyTest(t)

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "pre-first-byte 500")
			})
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) {
				if tc.name == "chat" {
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, "data: {\"id\":\"c2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"备用回复\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
					return
				}
				tc.writeOK(w, "备用回复")
			})

			w := tc.send(env, context.Background(), "conv-pre", true)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits(), "首字前失败应立即同请求换备用")

			adminInfo, _ := env.lastLogSnapshot()
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, "transient", sc["reason_class"])
			assert.NotContains(t, sc, "stream_break_action")
			assert.NotContains(t, sc, "stream_break_since_last_seconds")
		})
	}
}

// 9. 扣费：首断（stay）、又断（switch）各只结算一次，额度与旧代码完全相同。
func TestStreamBreakBillingStayAndSwitchEachSettleOnce(t *testing.T) {
	t.Run("chat_redis", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "sb-bill-chat", 2, 5, false)
		enableBreakLogsForTest(t)
		_, _ = useMiniRedisForCooldownPolicyTest(t)

		writeBrokenWithUsage := func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
				"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":7,\"total_tokens\":19}}\n\n"+
				"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
		}

		// 首断（stay）
		env.setPrimary(writeBrokenWithUsage)
		_ = env.sendChat("conv-bill", true)
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)
		var logs1 []model.Log
		require.NoError(t, model.LOG_DB.Where("type = ? AND model_name = ?", model.LogTypeConsume, env.modelName).Order("id asc").Find(&logs1).Error)
		require.Len(t, logs1, 1)
		assert.Equal(t, 12, logs1[0].PromptTokens)
		assert.Equal(t, 7, logs1[0].CompletionTokens)

		// 另一对话成功抵消全局计数
		env.clock.Advance(2 * time.Second)
		env.setPrimary(nil)
		require.Equal(t, http.StatusOK, env.sendChat("conv-other", false).Code)
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)

		// 又断（switch）
		env.clock.Advance(10 * time.Second)
		env.setPrimary(writeBrokenWithUsage)
		_ = env.sendChat("conv-bill", true)
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)
		var logsAll []model.Log
		require.NoError(t, model.LOG_DB.Where("type = ? AND model_name = ?", model.LogTypeConsume, env.modelName).Order("id asc").Find(&logsAll).Error)
		require.Len(t, logsAll, 3, "首断 1 条 + 别对话成功 1 条 + 又断 1 条")
		assert.Equal(t, logs1[0].Quota, logsAll[2].Quota, "首断与又断结算额度必须一致")
		assert.Equal(t, 12, logsAll[2].PromptTokens)
		assert.Equal(t, 7, logsAll[2].CompletionTokens)
	})

	t.Run("responses_redis", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "sb-bill-resp", 2, 5, false)
		env.enableTworkResponses()
		enableBreakLogsForTest(t)
		_, _ = useMiniRedisForCooldownPolicyTest(t)

		writeBrokenWithUsage := func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"写了一半\"}\n\n"+
				`data: {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"upstream dropped"},"usage":{"input_tokens":15,"output_tokens":9}}}`+"\n\n")
		}

		// 首断（stay）
		env.setPrimary(writeBrokenWithUsage)
		_ = env.sendResponses("conv-bill-r", true)
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)
		var logs1 []model.Log
		require.NoError(t, model.LOG_DB.Where("type = ? AND model_name = ?", model.LogTypeConsume, env.modelName).Order("id asc").Find(&logs1).Error)
		require.Len(t, logs1, 1)
		assert.Equal(t, 15, logs1[0].PromptTokens)
		assert.Equal(t, 9, logs1[0].CompletionTokens)

		// 另一对话成功抵消全局计数
		env.clock.Advance(2 * time.Second)
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
		require.Equal(t, http.StatusOK, env.sendResponses("conv-other-r", true).Code)
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)

		// 又断（switch）
		env.clock.Advance(10 * time.Second)
		env.setPrimary(writeBrokenWithUsage)
		_ = env.sendResponses("conv-bill-r", true)
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)
		var logsAll []model.Log
		require.NoError(t, model.LOG_DB.Where("type = ? AND model_name = ?", model.LogTypeConsume, env.modelName).Order("id asc").Find(&logsAll).Error)
		require.Len(t, logsAll, 3, "首断 1 条 + 别对话成功 1 条 + 又断 1 条")
		assert.Equal(t, logs1[0].Quota, logsAll[2].Quota, "首断与又断结算额度必须一致")
		assert.Equal(t, 15, logsAll[2].PromptTokens)
		assert.Equal(t, 9, logsAll[2].CompletionTokens)
	})
}

// 10. 真实样本（12-25 16:00:23 与 16:00:53，渠道 228）：同一对话并行两条先后断、间隔 30 秒、期间没有成功。
// 按对话算同一次断，但整渠道失败计数照旧：第二条仍停整个渠道，对话随之去备用。
func TestStreamBreakParallelBreaksWithoutSuccessStillCoolChannel(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "sb-parallel-cool-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			_, _ = useMiniRedisForCooldownPolicyTest(t)
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })

			firstEntered := make(chan struct{})
			secondEntered := make(chan struct{})
			firstFinished := make(chan struct{})
			var entered atomic.Int32
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				if entered.Add(1) == 1 {
					close(firstEntered)
					<-secondEntered
					env.clock.Advance(6 * time.Second)
					tc.writeBroken(w)
					return
				}
				close(secondEntered)
				<-firstFinished
				env.clock.Advance(30 * time.Second)
				tc.writeBroken(w)
			})
			go func() {
				defer close(firstFinished)
				_ = tc.send(env, context.Background(), "conv-1600", true)
			}()
			<-firstEntered
			_ = tc.send(env, context.Background(), "conv-1600", true)
			assert.Equal(t, []string{"primary", "primary"}, env.takeHits())

			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.True(t, cooling, "持续断流且期间无成功，仍应停整个渠道")

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, tc.send(env, context.Background(), "conv-1600", false).Code)
			assert.Equal(t, []string{"backup"}, env.takeHits())
		})
	}
}
