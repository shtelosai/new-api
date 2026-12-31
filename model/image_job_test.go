package model

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"gorm.io/gorm"
	"image"
	"image/png"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func imageJobFixture(t *testing.T) (*Token, *Token) {
	t.Helper()
	require.NoError(t, DB.AutoMigrate(&ImageJob{}, &ImageJobProjection{}, &ImageJobLogReceipt{}))
	for _, table := range []string{"image_jobs", "image_job_projections", "image_job_log_receipts", "tokens", "users", "channels", "abilities", "token_model_channels", "channel_model_disabled", "logs"} {
		require.NoError(t, DB.Exec("DELETE FROM "+table).Error)
	}
	u := User{Id: 9123, Username: "image-test", Status: common.UserStatusEnabled, Group: "default", Quota: 3000000}
	require.NoError(t, DB.Create(&u).Error)
	a := &Token{Id: 9124, UserId: u.Id, Key: "image-token-a", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 1000000, Group: "default"}
	b := &Token{Id: 9125, UserId: u.Id, Key: "image-token-b", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 1000000, Group: "default"}
	require.NoError(t, DB.Create(a).Error)
	require.NoError(t, DB.Create(b).Error)
	for i, family := range []string{"flare", "sunburst"} {
		modelName := "twork-image-" + family + "-async"
		c := Channel{Id: 9126 + i, Status: common.ChannelStatusEnabled, Models: modelName, Group: "default", Key: "adapter-key", BaseURL: common.GetPointer("http://127.0.0.1:9999/" + family), Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"kie","twork_image_family":"` + family + `"}`), Priority: common.GetPointer(int64(100 + i*100))}
		require.NoError(t, DB.Create(&c).Error)
		require.NoError(t, DB.Create(&Ability{Group: "default", Model: modelName, ChannelId: c.Id, Enabled: true, Priority: c.Priority}).Error)
		require.NoError(t, DB.Create(&TokenModelChannel{TokenId: a.Id, ModelId: modelName, ChannelId: c.Id}).Error)
	}
	return a, b
}

func TestImageJobViewKeepsLegacyFamilySlotAndReportsActualSunburst(t *testing.T) {
	view := (ImageJob{Resolution: "1k", ModelFamily: "sunburst"}).View()
	assert.Equal(t, "flare", view.ModelFamily)
	assert.Equal(t, "sunburst", view.UpstreamModelFamily)
	view = (ImageJob{Resolution: "4k", ModelFamily: "flare"}).View()
	assert.Equal(t, "sunburst", view.ModelFamily)
	assert.Equal(t, "flare", view.UpstreamModelFamily)
}

// 已发布的客户端和 tbackend 会核对 1k/2k/4k = 30/40/80，不相等就拒收图片；这个槽位不能跟着实际售价变。
func TestImageJobViewKeepsLegacyPriceSlot(t *testing.T) {
	for resolution, slot := range map[string]int{"1k": 30, "2k": 40, "4k": 80} {
		charged, _ := (ImageJobRequest{Resolution: resolution}).Price()
		assert.Equal(t, slot, (ImageJob{Resolution: resolution, PriceCents: charged}).View().PriceCents, resolution)
	}
}

// 改价前已经预扣的任务，结算按当时锁定的价格走。
func TestImageJobPriceChangeDoesNotBreakReservedJobs(t *testing.T) {
	a, _ := imageJobFixture(t)
	r := ImageJobRequest{ClientRequestID: "old-price", ClientSessionID: "s", Prompt: "杯子"}
	require.NoError(t, r.Normalize())
	job, _, err := CreateImageJob(context.Background(), a.Id, r)
	require.NoError(t, err)
	require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"price_cents": 30, "reserved_quota": 150000}).Error)
	settleableImageJob(t, job.ID)
	require.NoError(t, SettleImageJob(context.Background(), job.ID, true, ""))
	require.NoError(t, DB.First(job, "id = ?", job.ID).Error)
	assert.Equal(t, 150000, job.ChargedQuota)
}

func TestImageJobChannelQualityCapsChatRequests(t *testing.T) {
	for _, tc := range []struct{ quality, upTo2k, at4k string }{
		{"", "medium", "medium"},
		{"low", "low", "low"},
		{"medium", "medium", "medium"},
		{"high", "medium", "high"},
		{"xhigh", "medium", "high"},
		{"max", "medium", "high"},
	} {
		assert.Equal(t, tc.upTo2k, ImageJobRequest{Resolution: "1k", Quality: tc.quality}.ChannelQuality("2.6"), "1k %s", tc.quality)
		assert.Equal(t, tc.upTo2k, ImageJobRequest{Resolution: "2k", Quality: tc.quality}.ChannelQuality("2.6"), "2k %s", tc.quality)
		assert.Equal(t, tc.at4k, ImageJobRequest{Resolution: "4k", Quality: tc.quality}.ChannelQuality("2.6"), "4k %s", tc.quality)
	}
	// 2.5 的 Kie 和 sub2api 不接受画质参数，没填时保持不传；填了的同样封顶。
	assert.Empty(t, ImageJobRequest{Resolution: "2k"}.ChannelQuality("2.5"))
	assert.Equal(t, "medium", ImageJobRequest{Resolution: "2k", Quality: "max"}.ChannelQuality("2.5"))
	// 画布按自己的模型和价格走，不受对话的画质上限影响。
	assert.Equal(t, "max", ImageJobRequest{Resolution: "2k", Quality: "max", Model: "gpt-image-2.6-sunburst"}.ChannelQuality("2.6"))
	assert.Empty(t, ImageJobRequest{Resolution: "2k", Model: "gpt-image-2.6-sunburst"}.ChannelQuality("2.6"))
}

func TestImageJobReserveReplayConflictAndExactTokenOwnership(t *testing.T) {
	a, b := imageJobFixture(t)
	r := ImageJobRequest{ClientRequestID: "request-1", ClientSessionID: "session-1", Prompt: "一只蓝色杯子"}
	require.NoError(t, r.Normalize())
	j, created, err := CreateImageJob(context.Background(), a.Id, r)
	require.NoError(t, err)
	require.True(t, created)
	assert.Equal(t, 200000, j.ReservedQuota)
	assert.Equal(t, 40, j.PriceCents)
	require.NoError(t, DB.First(a, a.Id).Error)
	assert.Equal(t, 800000, a.RemainQuota)
	assert.Zero(t, a.UsedQuota)
	require.NoError(t, DB.Model(&Token{}).Where("id = ?", a.Id).Update("remain_quota", 0).Error)
	replay, created, err := CreateImageJob(context.Background(), a.Id, r)
	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, j.ID, replay.ID)
	r.Prompt = "另一个请求"
	_, _, err = CreateImageJob(context.Background(), a.Id, r)
	assert.ErrorIs(t, err, ErrImageJobConflict)
	_, err = GetImageJob(context.Background(), b.Id, j.ID)
	assert.ErrorIs(t, err, ErrImageJobNotFound)
	_, _, err = CreateImageJob(context.Background(), b.Id, r)
	assert.ErrorIs(t, err, ErrTworkRouteDenied)
}

func TestImageJobSettlementIsAtomicIdempotentAndPricedByResolution(t *testing.T) {
	for _, tc := range []struct {
		resolution   string
		quota, cents int
	}{{"1k", 200000, 40}, {"2k", 300000, 60}, {"4k", 400000, 80}} {
		t.Run(tc.resolution, func(t *testing.T) {
			a, _ := imageJobFixture(t)
			r := ImageJobRequest{ClientRequestID: "price", ClientSessionID: "s", Prompt: "杯子", Resolution: tc.resolution}
			require.NoError(t, r.Normalize())
			j, _, err := CreateImageJob(context.Background(), a.Id, r)
			require.NoError(t, err)
			require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", j.ID).Updates(map[string]any{"status": "settling", "channel_id": 9126, "result_hash": "digest", "actual_size": "1024x1024", "output_format": "png", "bytes": 123}).Error)
			require.NoError(t, SettleImageJob(context.Background(), j.ID, true, ""))
			require.NoError(t, SettleImageJob(context.Background(), j.ID, true, ""))
			require.NoError(t, SettleImageJob(context.Background(), j.ID, false, "late_failure"))
			j, err = GetImageJob(context.Background(), a.Id, j.ID)
			require.NoError(t, err)
			assert.Equal(t, "succeeded", j.Status)
			assert.Equal(t, tc.quota, j.ChargedQuota)
			assert.Zero(t, j.ReservedQuota)
			assert.Equal(t, tc.cents, j.PriceCents)
			require.NoError(t, DB.First(a, a.Id).Error)
			assert.Equal(t, 1000000-tc.quota, a.RemainQuota)
			assert.Equal(t, tc.quota, a.UsedQuota)
			var u User
			require.NoError(t, DB.First(&u, a.UserId).Error)
			assert.Equal(t, 3000000-tc.quota, u.Quota)
			assert.Equal(t, tc.quota, u.UsedQuota)
			assert.Equal(t, 1, u.RequestCount)
			require.NoError(t, ProjectImageJobLogs(context.Background()))
			require.NoError(t, ProjectImageJobLogs(context.Background()))
			var logs []Log
			require.NoError(t, LOG_DB.Where("request_id = ?", "imagejob_"+j.ID).Find(&logs).Error)
			require.Len(t, logs, 1)
			assert.Equal(t, tc.quota, logs[0].Quota)
		})
	}
}

func TestImageJobFailedSettlementReleasesOnceAndLeaseHasSingleOwner(t *testing.T) {
	a, _ := imageJobFixture(t)
	r := ImageJobRequest{ClientRequestID: "fail", ClientSessionID: "s", Prompt: "杯子"}
	require.NoError(t, r.Normalize())
	j, _, err := CreateImageJob(context.Background(), a.Id, r)
	require.NoError(t, err)
	now := time.Now().Unix()
	var owners int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, owner := range []string{"worker-a", "worker-b"} {
		wg.Add(1)
		go func(owner string) {
			defer wg.Done()
			claimed, e := ClaimImageJob(context.Background(), owner, now, 60)
			require.NoError(t, e)
			if claimed != nil {
				mu.Lock()
				owners++
				mu.Unlock()
			}
		}(owner)
	}
	wg.Wait()
	assert.Equal(t, 1, owners)
	revived, err := ClaimImageJob(context.Background(), "worker-restarted", now+61, 60)
	require.NoError(t, err)
	require.NotNil(t, revived)
	assert.Equal(t, j.ID, revived.ID)
	require.NoError(t, SettleImageJob(context.Background(), j.ID, false, "provider_rejected"))
	require.NoError(t, SettleImageJob(context.Background(), j.ID, false, "provider_rejected"))
	require.NoError(t, DB.First(a, a.Id).Error)
	assert.Equal(t, 1000000, a.RemainQuota)
	assert.Zero(t, a.UsedQuota)
	var u User
	require.NoError(t, DB.First(&u, a.UserId).Error)
	assert.Equal(t, 3000000, u.Quota)
}

func TestImageJobClaimNeverReturnsAStaleCandidate(t *testing.T) {
	for _, tc := range []struct {
		name       string
		nextPollIn int64
		claimable  bool
	}{{"别的 worker 推进后仍到期", 0, true}, {"别的 worker 推进后排到之后", 60, false}} {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := imageJobFixture(t)
			job, _, err := CreateImageJob(context.Background(), a.Id, ImageJobRequest{ClientRequestID: "stale", ClientSessionID: "s", Prompt: "杯子"})
			require.NoError(t, err)
			now := time.Now().Unix()
			advanced := false
			// 在取候选与抢租约之间插入另一个 worker 的一整步：改了渠道记录又以同一状态释放。
			require.NoError(t, DB.Callback().Query().After("gorm:query").Register("advance_between_read_and_claim", func(tx *gorm.DB) {
				// DryRun 是在拼子查询，还没真正取候选。
				if tx.Statement.Table != "image_jobs" || tx.DryRun || advanced {
					return
				}
				advanced = true
				// 取候选的事务随后就提交，借它写入等同于别的 worker 在抢租约之前推进完。
				require.NoError(t, tx.Session(&gorm.Session{NewDB: true}).Model(&ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"attempted_channels": "[9126]", "next_poll_at": now + tc.nextPollIn}).Error)
			}))
			t.Cleanup(func() { require.NoError(t, DB.Callback().Query().Remove("advance_between_read_and_claim")) })
			claimed, err := ClaimImageJob(context.Background(), "late-worker", now, 60)
			require.NoError(t, err)
			require.True(t, advanced)
			if !tc.claimable {
				assert.Nil(t, claimed)
				return
			}
			require.NotNil(t, claimed)
			assert.Equal(t, "[9126]", claimed.AttemptedChannels)
			assert.Equal(t, "late-worker", claimed.LeaseOwner)
		})
	}
}

// 生产库走读写分离：事务外的普通读可能落到只读节点、读到抢租约之前的旧行。
// 领取后返回的任务必须是主库上的最新状态，否则后续按租约写入全部失败、租约白占。
func TestImageJobClaimReadsBackOnPrimaryUnderReadWriteSplitting(t *testing.T) {
	a, _ := imageJobFixture(t)
	job, _, err := CreateImageJob(context.Background(), a.Id, ImageJobRequest{ClientRequestID: "split", ClientSessionID: "s", Prompt: "杯子"})
	require.NoError(t, err)
	replica, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "replica.db")), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, replica.AutoMigrate(&ImageJob{}))
	var before ImageJob
	require.NoError(t, DB.First(&before, "id = ?", job.ID).Error)
	require.NoError(t, replica.Create(&before).Error)

	require.NoError(t, DB.Callback().Query().Before("gorm:query").Register("route_reads_to_replica", func(tx *gorm.DB) {
		if _, inTransaction := tx.Statement.ConnPool.(gorm.TxCommitter); tx.Statement.Table == "image_jobs" && !inTransaction {
			tx.Statement.ConnPool = replica.ConnPool
		}
	}))
	t.Cleanup(func() { require.NoError(t, DB.Callback().Query().Remove("route_reads_to_replica")) })

	now := time.Now().Unix()
	claimed, err := ClaimImageJob(context.Background(), "worker-x", now, 60)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	assert.Equal(t, "worker-x", claimed.LeaseOwner)
	assert.Equal(t, now+60, claimed.LeaseUntil)
	require.NoError(t, UpdateImageJobLease(context.Background(), claimed, map[string]any{"next_poll_at": now + 3}), "领到的租约应能继续写入")

	// 只读节点还停在任务刚创建时：名额按主库算，不会因为看不到已提交的任务而继续放行。
	seedImageJobs(t, a.Id, "waiting", imageJobMaxSubmittingPerToken, ImageJob{Status: "running", CreatedAt: now, UpdatedAt: now, NextPollAt: now + 3})
	seedImageJobs(t, a.Id, "queued", 1, ImageJob{Status: "queued", CreatedAt: now})
	claimed, err = ClaimImageJob(context.Background(), "worker-y", now, 60)
	require.NoError(t, err)
	assert.Nil(t, claimed)
}

// 结算、重复结算、新建任务同时发生；金额锁顺序固定 token → job → 钱包。
// SQLite 下事务串行，只验证金额；行锁与死锁由 MySQL 入口用同一用例验证。
func TestImageJobConcurrentSettlementKeepsBalancesExact(t *testing.T) {
	a, b := imageJobFixture(t)
	other := User{Id: 9223, Username: "image-other", AffCode: "image-other", Status: common.UserStatusEnabled, Group: "default", Quota: 3000000}
	require.NoError(t, DB.Create(&other).Error)
	c := &Token{Id: 9224, UserId: other.Id, Key: "image-token-c", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 1000000, Group: "default"}
	require.NoError(t, DB.Create(c).Error)
	for _, token := range []*Token{b, c} {
		for i, family := range []string{"flare", "sunburst"} {
			require.NoError(t, DB.Create(&TokenModelChannel{TokenId: token.Id, ModelId: "twork-image-" + family + "-async", ChannelId: 9126 + i}).Error)
		}
	}
	tokens := []*Token{a, b, c}
	// 每个令牌同时最多预扣 6 笔。
	require.NoError(t, DB.Model(&Token{}).Where("id IN ?", []int{a.Id, b.Id, c.Id}).Update("remain_quota", 1500000).Error)
	ctx := context.Background()
	succeed := map[string]bool{}
	for _, token := range tokens {
		for i := range 4 {
			job, _, err := CreateImageJob(ctx, token.Id, ImageJobRequest{ClientRequestID: fmt.Sprintf("old-%d", i), ClientSessionID: "s", Prompt: "杯子"})
			require.NoError(t, err)
			succeed[job.ID] = i%2 == 0
			if succeed[job.ID] {
				require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"status": "settling", "channel_id": 9126, "result_hash": "digest", "actual_size": "1024x1024", "output_format": "png", "bytes": 123}).Error)
			}
		}
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures []error
	record := func(err error) {
		if err == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		failures = append(failures, err)
	}
	for worker := range 4 {
		wg.Go(func() {
			for {
				job, err := ClaimImageJob(ctx, fmt.Sprintf("worker-%d", worker), time.Now().Unix(), 60)
				if err != nil || job == nil {
					record(err)
					return
				}
				// 本用例新建的任务保持排队，只结算预置任务；租约留着避免重复领取。
				if success, preset := succeed[job.ID]; preset {
					record(SettleImageJob(ctx, job.ID, success, "provider_rejected", job.LeaseOwner))
				}
			}
		})
	}
	for id, success := range succeed {
		wg.Go(func() { record(SettleImageJob(ctx, id, success, "provider_rejected")) })
	}
	for _, token := range tokens {
		wg.Go(func() {
			for i := range 2 {
				_, _, err := CreateImageJob(ctx, token.Id, ImageJobRequest{ClientRequestID: fmt.Sprintf("new-%d", i), ClientSessionID: "s", Prompt: "杯子"})
				record(err)
			}
		})
	}
	wg.Wait()
	require.Empty(t, failures)

	// 每个令牌：2 笔成功扣费、2 笔失败退回、2 笔新任务仍预扣。
	for _, token := range tokens {
		var current Token
		require.NoError(t, DB.First(&current, token.Id).Error)
		assert.Equal(t, 1500000-4*200000, current.RemainQuota)
		assert.Equal(t, 2*200000, current.UsedQuota)
	}
	for userID, tokenCount := range map[int]int{a.UserId: 2, other.Id: 1} {
		var user User
		require.NoError(t, DB.First(&user, userID).Error)
		assert.Equal(t, 3000000-tokenCount*4*200000, user.Quota)
		assert.Equal(t, tokenCount*2*200000, user.UsedQuota)
		assert.Equal(t, tokenCount*2, user.RequestCount)
	}
	var channel Channel
	require.NoError(t, DB.First(&channel, 9126).Error)
	assert.Equal(t, int64(6*200000), channel.UsedQuota)
	require.NoError(t, ProjectImageJobLogs(ctx))
	var logs int64
	require.NoError(t, LOG_DB.Model(&Log{}).Where("request_id LIKE ?", "imagejob_%").Count(&logs).Error)
	assert.Equal(t, int64(6), logs)
}

func TestImageJobManualRefundOnlyTakesUnfinishedTasksOlderThanADay(t *testing.T) {
	a, _ := imageJobFixture(t)
	ctx := context.Background()
	now := time.Now().Unix()
	create := func(requestID string, age int64) *ImageJob {
		job, _, err := CreateImageJob(ctx, a.Id, ImageJobRequest{ClientRequestID: requestID, ClientSessionID: "s", Prompt: "保密的提示词"})
		require.NoError(t, err)
		require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"status": "unknown", "created_at": now - age}).Error)
		return job
	}
	stuck := create("stuck", ImageJobReviewAfterSeconds+60)
	fresh := create("fresh", ImageJobReviewAfterSeconds-60)
	finished := create("finished", ImageJobReviewAfterSeconds+120)
	require.NoError(t, SettleImageJob(ctx, finished.ID, false, "provider_rejected"))

	items, total, reserved, err := ListStuckImageJobs(ctx, now, 0, 10)
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, stuck.ID, items[0].ID)
	assert.Equal(t, int64(1), total)
	assert.Equal(t, int64(200000), reserved)
	encoded, err := common.Marshal(items)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "保密的提示词")

	_, err = RefundStuckImageJob(ctx, "ij_missing", now)
	assert.ErrorIs(t, err, ErrImageJobNotFound)
	_, err = RefundStuckImageJob(ctx, fresh.ID, now)
	assert.ErrorIs(t, err, ErrImageJobTooRecent)
	_, err = RefundStuckImageJob(ctx, finished.ID, now)
	assert.ErrorIs(t, err, ErrImageJobSettled)
	refunded, err := RefundStuckImageJob(ctx, stuck.ID, now)
	require.NoError(t, err)
	assert.Equal(t, 200000, refunded.ReservedQuota)
	_, err = RefundStuckImageJob(ctx, stuck.ID, now)
	assert.ErrorIs(t, err, ErrImageJobSettled)

	current, err := GetImageJob(ctx, a.Id, stuck.ID)
	require.NoError(t, err)
	assert.Equal(t, "failed", current.Status)
	assert.Equal(t, ImageJobErrorManualRefund, current.ErrorCode)
	require.NoError(t, DB.First(a, a.Id).Error)
	assert.Equal(t, 1000000-200000, a.RemainQuota, "只剩未满一天任务的预扣")
}

// 人工退款、重复点击与 worker 结算抢同一批任务：每个任务只结算一次。
func TestImageJobConcurrentRefundsSettleEachTaskOnce(t *testing.T) {
	a, _ := imageJobFixture(t)
	ctx := context.Background()
	now := time.Now().Unix()
	var ids []string
	for i := range 5 {
		job, _, err := CreateImageJob(ctx, a.Id, ImageJobRequest{ClientRequestID: fmt.Sprintf("race-%d", i), ClientSessionID: "s", Prompt: "杯子"})
		require.NoError(t, err)
		require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"status": "settling", "channel_id": 9126, "result_hash": "digest", "actual_size": "1024x1024", "output_format": "png", "bytes": 123, "created_at": now - ImageJobReviewAfterSeconds - 60}).Error)
		ids = append(ids, job.ID)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	refunds := map[string]int{}
	var unexpected []error
	record := func(err error) {
		if err == nil || errors.Is(err, ErrImageJobSettled) {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		unexpected = append(unexpected, err)
	}
	for _, id := range ids {
		for range 3 {
			wg.Go(func() {
				job, err := RefundStuckImageJob(ctx, id, now)
				record(err)
				if job != nil {
					mu.Lock()
					refunds[id]++
					mu.Unlock()
				}
			})
		}
		wg.Go(func() { record(SettleImageJob(ctx, id, true, "")) })
	}
	wg.Wait()
	require.Empty(t, unexpected)

	charged := 0
	for _, id := range ids {
		job, err := GetImageJob(ctx, a.Id, id)
		require.NoError(t, err)
		assert.Zero(t, job.ReservedQuota)
		if job.Status == "succeeded" {
			assert.Zero(t, refunds[id])
			charged += job.ChargedQuota
		} else {
			assert.Equal(t, 1, refunds[id])
			assert.Zero(t, job.ChargedQuota)
		}
	}
	require.NoError(t, DB.First(a, a.Id).Error)
	assert.Equal(t, 1000000-charged, a.RemainQuota)
	assert.Equal(t, charged, a.UsedQuota)
	var user User
	require.NoError(t, DB.First(&user, a.UserId).Error)
	assert.Equal(t, 3000000-charged, user.Quota)
	assert.Equal(t, charged, user.UsedQuota)
}

func TestImageJobRuntimeNeverEntersLegacySelection(t *testing.T) {
	a, _ := imageJobFixture(t)
	channels, err := ImageJobChannels(context.Background(), a.Id, ImageJobRequest{Resolution: "1k", Size: "1:1", Background: "opaque"})
	require.NoError(t, err)
	require.Len(t, channels, 2)
	for _, channel := range channels {
		assert.False(t, channel.AllowsLegacyRuntime())
	}
	ids, err := legacyChannelIDs("default", "twork-image-flare-async")
	require.NoError(t, err)
	assert.Empty(t, ids)
	for _, channel := range channels {
		require.NoError(t, DB.Create(&ChannelModelDisabled{ChannelId: channel.Id, Model: channel.Models, Source: "manual"}).Error)
	}
	channels, err = ImageJobChannels(context.Background(), a.Id, ImageJobRequest{Resolution: "1k", Size: "1:1", Background: "opaque"})
	require.NoError(t, err)
	assert.Empty(t, channels)
}

func TestImageJobReservationRollsBackBothBalancesWhenInsertFails(t *testing.T) {
	a, _ := imageJobFixture(t)
	require.NoError(t, DB.Callback().Create().Before("gorm:create").Register("reject_image_job", func(tx *gorm.DB) {
		if tx.Statement.Table == "image_jobs" {
			tx.AddError(errors.New("disk full"))
		}
	}))
	t.Cleanup(func() { require.NoError(t, DB.Callback().Create().Remove("reject_image_job")) })
	_, _, err := CreateImageJob(context.Background(), a.Id, ImageJobRequest{ClientRequestID: "rollback", ClientSessionID: "s", Prompt: "杯子"})
	require.Error(t, err)
	require.NoError(t, DB.First(a, a.Id).Error)
	assert.Equal(t, 1000000, a.RemainQuota)
	var user User
	require.NoError(t, DB.First(&user, a.UserId).Error)
	assert.Equal(t, 3000000, user.Quota)
	var count int64
	require.NoError(t, DB.Model(&ImageJob{}).Count(&count).Error)
	assert.Zero(t, count)
}

func TestImageJobLeaseRejectsStaleSettlementAndCapabilityFiltering(t *testing.T) {
	a, _ := imageJobFixture(t)
	request := ImageJobRequest{ClientRequestID: "lease", ClientSessionID: "s", Prompt: "杯子"}
	require.NoError(t, request.Normalize())
	job, _, err := CreateImageJob(context.Background(), a.Id, request)
	require.NoError(t, err)
	require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{"lease_owner": "current-worker", "lease_until": time.Now().Unix() + 60}).Error)
	assert.ErrorIs(t, SettleImageJob(context.Background(), job.ID, false, "failure", "stale-worker"), ErrImageJobLease)
	current, err := GetImageJob(context.Background(), a.Id, job.ID)
	require.NoError(t, err)
	assert.Equal(t, 200000, current.ReservedQuota)
	for _, r := range []ImageJobRequest{{Resolution: "1k", Size: "1:1", OutputFormat: "webp"}, {Resolution: "1k", Size: "5:4"}, {Resolution: "1k", Size: "1:1", MaskURL: "https://example.test/mask.png"}, {Resolution: "1k", Size: "1:1", Quality: "high"}} {
		channels, err := ImageJobChannels(context.Background(), a.Id, r)
		require.NoError(t, err)
		assert.Empty(t, channels)
	}
	channels, err := ImageJobChannels(context.Background(), a.Id, ImageJobRequest{Resolution: "1k", Size: "1:1", Background: "transparent"})
	require.NoError(t, err)
	require.Len(t, channels, 2)
	require.NoError(t, DB.Model(&Token{}).Where("id = ?", a.Id).Updates(map[string]any{"model_limits_enabled": true, "model_limits": "another-model"}).Error)
	channels, err = ImageJobChannels(context.Background(), a.Id, request)
	require.NoError(t, err)
	assert.Empty(t, channels)
}

func TestImageJobRuntimeRejectsAmbiguousProviderAndFamilySettings(t *testing.T) {
	for _, settings := range []string{`{"twork_runtime":"image_async","twork_image_provider":"kie","twork_image_provider":"apimart","twork_image_family":"flare"}`, `{"twork_runtime":"image_async","Twork_Image_Provider":"kie","twork_image_family":"flare"}`, `{"twork_runtime":"image_async","twork_image_provider":"Kie","twork_image_family":"flare"}`, `{"twork_runtime":"image_async","twork_image_provider":"kie","twork_image_family":null}`, `{"twork_runtime":"image_async","twork_image_provider":"kie","twork_image_family":"sunburst","twork_wire_api":"responses"}`} {
		ch := Channel{Setting: &settings}
		_, err := ch.TworkRuntime()
		assert.Error(t, err)
		assert.False(t, ch.AllowsLegacyRuntime())
	}
}

func TestImageJobListReturnsNewestSessionTasksWithOwnerScopedCursor(t *testing.T) {
	a, b := imageJobFixture(t)
	for i := 0; i < 3; i++ {
		require.NoError(t, DB.Create(&ImageJob{ID: ImageJobID(a.Id, fmt.Sprint(i)), TokenID: a.Id, ClientRequestID: fmt.Sprint(i), ClientSessionID: "s", Status: "failed", CreatedAt: int64(100 + i)}).Error)
	}
	require.NoError(t, DB.Create(&ImageJob{ID: ImageJobID(a.Id, "other"), TokenID: a.Id, ClientRequestID: "other", ClientSessionID: "different", Status: "failed", CreatedAt: 200}).Error)
	jobs, err := ListImageJobs(context.Background(), a.Id, "s", "")
	require.NoError(t, err)
	require.Len(t, jobs, 3)
	assert.Equal(t, int64(102), jobs[0].CreatedAt)
	next, err := ListImageJobs(context.Background(), a.Id, "s", jobs[0].ID)
	require.NoError(t, err)
	require.Len(t, next, 2)
	assert.Equal(t, int64(101), next[0].CreatedAt)
	_, err = ListImageJobs(context.Background(), b.Id, "s", jobs[0].ID)
	assert.ErrorIs(t, err, ErrImageJobNotFound)
}

func TestImageJobReferenceDecodedLimitRejectsOneExtraByte(t *testing.T) {
	var encodedImage bytes.Buffer
	require.NoError(t, png.Encode(&encodedImage, image.NewNRGBA(image.Rect(0, 0, 64, 64))))
	for _, tc := range []struct {
		name  string
		limit int
		mask  bool
	}{{"reference", 20 << 20, false}, {"mask", 4 << 20, true}} {
		t.Run(tc.name, func(t *testing.T) {
			data := make([]byte, tc.limit+1)
			copy(data, encodedImage.Bytes())
			// 这些边界的 +1 字节仍有相同的 Base64 EncodedLen，必须检查真实解码长度。
			assert.Equal(t, base64.StdEncoding.EncodedLen(tc.limit), base64.StdEncoding.EncodedLen(tc.limit+1))
			for _, extra := range []int{0, 1} {
				input := "data:image/png;base64," + base64.StdEncoding.EncodeToString(data[:tc.limit+extra])
				r := ImageJobRequest{ClientRequestID: "limit", ClientSessionID: "s", Prompt: "杯子"}
				if tc.mask {
					r.ImageURLs = []string{"data:image/png;base64," + base64.StdEncoding.EncodeToString(encodedImage.Bytes())}
					r.MaskURL = input
				} else {
					r.ImageURLs = []string{input}
				}
				err := r.Normalize()
				if extra == 0 {
					require.NoError(t, err)
				} else {
					assert.EqualError(t, err, "参考图 Base64 无效或超过大小限制")
				}
			}
		})
	}
}

func TestImageJobLeasePicksUnpolledTasksBeforeOlderRunningTasks(t *testing.T) {
	a, _ := imageJobFixture(t)
	now := time.Now().Unix()
	oldest := ImageJob{ID: ImageJobID(a.Id, "old"), TokenID: a.Id, ClientRequestID: "old", ClientSessionID: "s", Status: "running", CreatedAt: now - 100, NextPollAt: now}
	newest := ImageJob{ID: ImageJobID(a.Id, "new"), TokenID: a.Id, ClientRequestID: "new", ClientSessionID: "s", Status: "queued", CreatedAt: now - 1, NextPollAt: 0}
	require.NoError(t, DB.Create(&oldest).Error)
	require.NoError(t, DB.Create(&newest).Error)
	claimed, err := ClaimImageJob(context.Background(), "fair-worker", now, 60)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	assert.Equal(t, newest.ID, claimed.ID)
}

func seedImageJobs(t *testing.T, tokenID int, prefix string, count int, fields ImageJob) []string {
	t.Helper()
	ids := make([]string, 0, count)
	for i := range count {
		job := fields
		job.ClientRequestID = fmt.Sprintf("%s-%d", prefix, i)
		job.ID, job.TokenID, job.ClientSessionID = ImageJobID(tokenID, job.ClientRequestID), tokenID, "s"
		require.NoError(t, DB.Create(&job).Error)
		ids = append(ids, job.ID)
	}
	return ids
}

// 一个用户的下载占着 worker 时，空出来的 worker 先给手上没有任务在做的用户，哪怕那个用户的任务来得更晚。
func TestImageJobClaimServesTheLeastBusyTokenFirst(t *testing.T) {
	a, b := imageJobFixture(t)
	now := time.Now().Unix()
	seedImageJobs(t, a.Id, "downloading", 3, ImageJob{Status: "downloading", CreatedAt: now - 900, LeaseOwner: "busy", LeaseUntil: now + 100})
	seedImageJobs(t, a.Id, "due", 30, ImageJob{Status: "running", CreatedAt: now - 800, NextPollAt: now - 200})
	late := seedImageJobs(t, b.Id, "late", 1, ImageJob{Status: "running", CreatedAt: now - 5, NextPollAt: now})[0]

	claimed, err := ClaimImageJob(context.Background(), "worker", now, 60)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	assert.Equal(t, late, claimed.ID)

	// 别人没有到期任务时，批量用户照常用满剩下的 worker。
	claimed, err = ClaimImageJob(context.Background(), "worker", now, 60)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	assert.Equal(t, a.Id, claimed.TokenID)
}

func TestImageJobClaimHoldsBackQueuedTasksBeyondTheTokenLimit(t *testing.T) {
	a, b := imageJobFixture(t)
	now := time.Now().Unix()
	claim := func() string {
		job, err := ClaimImageJob(context.Background(), "worker", now, 60)
		require.NoError(t, err)
		if job == nil {
			return ""
		}
		return job.ID
	}
	set := func(id string, fields map[string]any) {
		require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", id).Updates(fields).Error)
	}
	// 上游正在生成的再多也不占名额。
	seedImageJobs(t, a.Id, "generating", 30, ImageJob{Status: "running", ProviderTaskID: "up", CreatedAt: now - 900, NextPollAt: now + 60})
	waiting := seedImageJobs(t, a.Id, "waiting", imageJobMaxSubmittingPerToken, ImageJob{Status: "running", CreatedAt: now - 800, UpdatedAt: now, NextPollAt: now + 3})
	queued := seedImageJobs(t, a.Id, "queued", 3, ImageJob{Status: "queued", CreatedAt: now - 600})
	assert.Empty(t, claim(), "到上限后不再提交新图")

	other := seedImageJobs(t, b.Id, "other", 1, ImageJob{Status: "queued", CreatedAt: now})[0]
	assert.Equal(t, other, claim(), "上限按用户算，不影响别人")

	// 上限只挡新提交：在途任务的 worker 中断、租约过期后仍能接着做，且没腾出名额。
	set(waiting[0], map[string]any{"status": "submitting", "lease_owner": "dead", "lease_until": now - 1, "next_poll_at": 0})
	assert.Equal(t, waiting[0], claim())
	assert.Empty(t, claim())

	// 上游受理一张只补一张，刚领走还没改状态的也占名额。
	set(waiting[1], map[string]any{"provider_task_id": "up"})
	assert.Contains(t, queued, claim())
	assert.Empty(t, claim())

	// 结果未知可能停留数天、适配服务丢失的任务会一直查询报错退避，都不能让该用户再也出不了新图。
	set(waiting[2], map[string]any{"status": "unknown"})
	assert.Contains(t, queued, claim())
	assert.Empty(t, claim())
	set(waiting[3], map[string]any{"updated_at": now - 29, "next_poll_at": now + 1})
	assert.Contains(t, queued, claim())
}

// 多个实例同时领取：每个任务只归一个 worker，两个用户的任务都领完。
func TestImageJobConcurrentClaimsNeverShareATask(t *testing.T) {
	a, b := imageJobFixture(t)
	now := time.Now().Unix()
	seedImageJobs(t, a.Id, "batch", 40, ImageJob{Status: "running", CreatedAt: now - 900, NextPollAt: now - 100})
	seedImageJobs(t, b.Id, "single", 3, ImageJob{Status: "queued", CreatedAt: now})
	var mu sync.Mutex
	owners := map[string][]string{}
	var failures []error
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			owner := fmt.Sprintf("worker-%d", worker)
			// 落空一轮只说明候选刚被别人领走，全部领完才停。
			for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
				job, err := ClaimImageJob(context.Background(), owner, now, 60)
				mu.Lock()
				if err != nil {
					failures = append(failures, err)
				} else if job != nil {
					owners[job.ID] = append(owners[job.ID], job.LeaseOwner)
				}
				done := err != nil || len(owners) == 43
				mu.Unlock()
				if done {
					return
				}
			}
		})
	}
	wg.Wait()
	require.Empty(t, failures)
	require.Len(t, owners, 43)
	for id, claimedBy := range owners {
		assert.Len(t, claimedBy, 1, id)
	}
}

func TestImageJobFallsBackToLowerPriorityAuthorizedChannelAtEveryResolution(t *testing.T) {
	for _, resolution := range []string{"1k", "2k", "4k"} {
		t.Run(resolution, func(t *testing.T) {
			token, _ := imageJobFixture(t)
			request := ImageJobRequest{ClientRequestID: "sunburst-policy", ClientSessionID: "s", Prompt: "杯子", Resolution: resolution, OutputFormat: "png"}
			require.NoError(t, request.Normalize())
			channels, err := ImageJobChannels(context.Background(), token.Id, request)
			require.NoError(t, err)
			require.Len(t, channels, 2)
			assert.Equal(t, 9127, channels[0].Id)
			assert.Equal(t, 9126, channels[1].Id)
			require.NoError(t, DB.Model(&Token{}).Where("id = ?", token.Id).Updates(map[string]any{"model_limits_enabled": true, "model_limits": "twork-image-flare-async"}).Error)
			channels, err = ImageJobChannels(context.Background(), token.Id, request)
			require.NoError(t, err)
			require.Len(t, channels, 1)
			assert.Equal(t, 9126, channels[0].Id)
			require.NoError(t, DB.Where("token_id = ? AND channel_id = ?", token.Id, 9126).Delete(&TokenModelChannel{}).Error)
			channels, err = ImageJobChannels(context.Background(), token.Id, request)
			require.NoError(t, err)
			assert.Empty(t, channels)
		})
	}
}

func TestImageJobSub2APICandidatesAndFamilyPriority(t *testing.T) {
	token, _ := imageJobFixture(t)
	name := "twork-image-sunburst-async"
	for _, c := range []struct {
		id       int
		provider string
		priority int64
	}{{204, "apimart", 400}, {205, "sub2api", 300}, {203, "kie", 200}} {
		channel := Channel{Id: c.id, Status: common.ChannelStatusEnabled, Models: name, Group: "default", Key: "test", BaseURL: common.GetPointer("http://127.0.0.1:8320/sub2api-async"), Priority: common.GetPointer(c.priority), Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"` + c.provider + `","twork_image_family":"sunburst"}`)}
		require.NoError(t, DB.Create(&channel).Error)
		require.NoError(t, DB.Create(&Ability{Group: "default", Model: name, ChannelId: c.id, Enabled: true}).Error)
		require.NoError(t, DB.Create(&TokenModelChannel{TokenId: token.Id, ModelId: name, ChannelId: c.id}).Error)
	}
	for _, res := range []string{"1k", "2k", "4k"} {
		channels, err := ImageJobChannels(context.Background(), token.Id, ImageJobRequest{Resolution: res, Size: "1:1"})
		require.NoError(t, err)
		ids := []int{}
		for _, ch := range channels {
			ids = append(ids, ch.Id)
		}
		if res == "1k" {
			require.GreaterOrEqual(t, len(ids), 3)
			assert.Equal(t, []int{204, 205, 203}, ids[:3])
		} else {
			assert.NotContains(t, ids, 205)
		}
	}
	for _, r := range []ImageJobRequest{
		{ImageURLs: []string{"https://example.com/a.png"}}, {MaskURL: "mask"}, {Quality: "low"}, {OutputFormat: "webp"}, {OutputCompression: common.GetPointer(0)}, {Background: "transparent"}, {Size: "21:9"},
	} {
		r.Resolution = "1k"
		if r.Size == "" {
			r.Size = "1:1"
		}
		channels, err := ImageJobChannels(context.Background(), token.Id, r)
		require.NoError(t, err)
		for _, ch := range channels {
			assert.NotEqual(t, 205, ch.Id)
		}
	}
}

func TestImageJobOrdersAllVersionsAndFamiliesByPriority(t *testing.T) {
	token, _ := imageJobFixture(t)
	require.NoError(t, DB.Exec("DELETE FROM channels").Error)
	require.NoError(t, DB.Exec("DELETE FROM abilities").Error)
	require.NoError(t, DB.Exec("DELETE FROM token_model_channels").Error)
	for _, c := range []struct {
		id       int
		provider string
		family   string
		version  string
		priority int64
	}{
		{204, "apimart", "sunburst", "", 90}, {274, "sub2api", "sunburst", "", 80}, {203, "kie", "sunburst", "", 70}, {202, "apimart", "flare", "", 60},
		{291, "supergpt", "flare", "2.6", 200}, {290, "apimart", "flare", "2.6", 300}, {289, "supergpt", "sunburst", "2.6", 400}, {288, "apimart", "sunburst", "2.6", 500},
	} {
		name := "twork-image-" + c.family + "-async"
		setting := `{"twork_runtime":"image_async","twork_image_provider":"` + c.provider + `","twork_image_family":"` + c.family + `"`
		if c.version != "" {
			setting += `,"twork_image_version":"` + c.version + `"`
		}
		channel := Channel{Id: c.id, Status: common.ChannelStatusEnabled, Models: name, Group: "default", Key: "test", BaseURL: common.GetPointer("http://127.0.0.1:8320/" + c.provider), Priority: common.GetPointer(c.priority), Setting: common.GetPointer(setting + "}")}
		runtime, err := channel.TworkRuntime()
		require.NoError(t, err)
		require.Equal(t, "image_async", runtime)
		require.NoError(t, DB.Create(&channel).Error)
		require.NoError(t, DB.Create(&Ability{Group: "default", Model: name, ChannelId: c.id, Enabled: true}).Error)
		require.NoError(t, DB.Create(&TokenModelChannel{TokenId: token.Id, ModelId: name, ChannelId: c.id}).Error)
	}
	ids := func(r ImageJobRequest) []int {
		channels, err := ImageJobChannels(context.Background(), token.Id, r)
		require.NoError(t, err)
		out := []int{}
		for _, ch := range channels {
			out = append(out, ch.Id)
		}
		return out
	}
	// 2.6：APIMart Sunburst → supergpt Sunburst → APIMart Flare → supergpt Flare，之后才是原有 2.5 渠道。
	assert.Equal(t, []int{288, 289, 290, 291, 204, 274, 203, 202}, ids(ImageJobRequest{Resolution: "1k", Size: "1:1"}))
	// supergpt 不支持透明背景和 webp，直接跳过，不影响其余顺序。
	assert.Equal(t, []int{288, 290, 204, 203, 202}, ids(ImageJobRequest{Resolution: "1k", Size: "1:1", Background: "transparent"}))
	assert.NotContains(t, ids(ImageJobRequest{Resolution: "2k", Size: "16:9", OutputFormat: "webp"}), 289)
	// 画质封顶后不会超过 supergpt 支持的 high，填了 max 也能由它兜底。
	assert.Contains(t, ids(ImageJobRequest{Resolution: "4k", Size: "16:9", Quality: "max"}), 289)
	byID := map[int]string{}
	var channels []Channel
	require.NoError(t, DB.Find(&channels).Error)
	for _, ch := range channels {
		_, family, _ := ch.ImageJobProvider()
		byID[ch.Id] = ch.ImageJobUpstreamModel(family)
	}
	assert.Equal(t, "gpt-image-2.6-sunburst", byID[288])
	assert.Equal(t, "gpt-image-2.6-flare", byID[291])
	assert.Equal(t, "gpt-image-2.5-sunburst", byID[204])
}

func TestImageJobVersionRejectsUnknownValues(t *testing.T) {
	for _, setting := range []string{
		`{"twork_runtime":"image_async","twork_image_provider":"apimart","twork_image_family":"flare","twork_image_version":"2.7"}`,
		`{"twork_runtime":"image_async","twork_image_provider":"apimart","twork_image_family":"flare","twork_image_version":"nano-banana-4"}`,
		`{"twork_runtime":"image_async","twork_image_provider":"apimart","twork_image_family":"flare","twork_image_version":2.6}`,
	} {
		channel := Channel{Setting: common.GetPointer(setting)}
		_, err := channel.ImageJobVersion()
		assert.Error(t, err, setting)
		_, err = channel.TworkRuntime()
		assert.Error(t, err, setting)
	}
}

func TestImageJobKie26FilteringAndOrdering(t *testing.T) {
	token, _ := imageJobFixture(t)
	require.NoError(t, DB.Exec("DELETE FROM channels").Error)
	require.NoError(t, DB.Exec("DELETE FROM abilities").Error)
	require.NoError(t, DB.Exec("DELETE FROM token_model_channels").Error)
	for _, c := range []struct {
		id       int
		provider string
		family   string
		version  string
		priority int64
	}{
		{301, "apimart", "sunburst", "2.6", 500},
		{302, "kie", "sunburst", "2.6", 400},
		{303, "supergpt", "sunburst", "2.6", 300},
		{304, "kie", "sunburst", "", 90},
	} {
		name := "twork-image-" + c.family + "-async"
		setting := `{"twork_runtime":"image_async","twork_image_provider":"` + c.provider + `","twork_image_family":"` + c.family + `"`
		if c.version != "" {
			setting += `,"twork_image_version":"` + c.version + `"`
		}
		channel := Channel{Id: c.id, Status: common.ChannelStatusEnabled, Models: name, Group: "default", Key: "test", BaseURL: common.GetPointer("http://127.0.0.1:8320/" + c.provider), Priority: common.GetPointer(c.priority), Setting: common.GetPointer(setting + "}")}
		require.NoError(t, DB.Create(&channel).Error)
		require.NoError(t, DB.Create(&Ability{Group: "default", Model: name, ChannelId: c.id, Enabled: true}).Error)
		require.NoError(t, DB.Create(&TokenModelChannel{TokenId: token.Id, ModelId: name, ChannelId: c.id}).Error)
	}
	ids := func(r ImageJobRequest) []int {
		channels, err := ImageJobChannels(context.Background(), token.Id, r)
		require.NoError(t, err)
		out := make([]int, 0, len(channels))
		for _, ch := range channels {
			out = append(out, ch.Id)
		}
		return out
	}

	// 只按优先级：apimart → kie → supergpt → 2.5 kie。
	assert.Equal(t, []int{301, 302, 303, 304}, ids(ImageJobRequest{Resolution: "1k", Size: "1:1"}))

	// 全特性请求：Kie 2.6 选中，Kie 2.5 与 supergpt 被过滤。
	full := ImageJobRequest{
		Resolution:        "2k",
		Size:              "5:4",
		Quality:           "high",
		OutputFormat:      "webp",
		OutputCompression: common.GetPointer(80),
		Background:        "transparent",
		ImageURLs:         []string{"https://example.test/ref.png"},
		MaskURL:           "https://example.test/mask.png",
	}
	assert.Equal(t, []int{301, 302}, ids(full))
	assert.True(t, ImageJobKieSize("2.6", "5:4"))
	assert.False(t, ImageJobKieSize("2.5", "5:4"))
}

func TestImageJobNanoBanana3OrderingFilteringAndUpstreamModel(t *testing.T) {
	token, _ := imageJobFixture(t)
	require.NoError(t, DB.Exec("DELETE FROM channels").Error)
	require.NoError(t, DB.Exec("DELETE FROM abilities").Error)
	require.NoError(t, DB.Exec("DELETE FROM token_model_channels").Error)
	for _, c := range []struct {
		id       int
		provider string
		family   string
		version  string
		priority int64
	}{
		{501, "kie", "sunburst", "nano-banana-3", 600},
		{502, "apimart", "sunburst", "nano-banana-3", 550},
		{503, "apimart", "sunburst", "2.6", 700},
		{504, "kie", "sunburst", "2.6", 450},
		{505, "apimart", "flare", "2.6", 300},
		{506, "kie", "sunburst", "2.5", 200},
		{507, "supergpt", "sunburst", "nano-banana-3", 900},
	} {
		name := "twork-image-" + c.family + "-async"
		setting := `{"twork_runtime":"image_async","twork_image_provider":"` + c.provider + `","twork_image_family":"` + c.family + `","twork_image_version":"` + c.version + `"}`
		channel := Channel{
			Id:       c.id,
			Status:   common.ChannelStatusEnabled,
			Models:   name,
			Group:    "default",
			Key:      "test",
			BaseURL:  common.GetPointer("http://127.0.0.1:8320/" + c.provider),
			Priority: common.GetPointer(c.priority),
			Setting:  common.GetPointer(setting),
		}
		runtime, err := channel.TworkRuntime()
		require.NoError(t, err)
		require.Equal(t, "image_async", runtime)
		require.NoError(t, DB.Create(&channel).Error)
		require.NoError(t, DB.Create(&Ability{Group: "default", Model: name, ChannelId: c.id, Enabled: true}).Error)
		require.NoError(t, DB.Create(&TokenModelChannel{TokenId: token.Id, ModelId: name, ChannelId: c.id}).Error)
	}
	ids := func(r ImageJobRequest) []int {
		channels, err := ImageJobChannels(context.Background(), token.Id, r)
		require.NoError(t, err)
		out := make([]int, 0, len(channels))
		for _, ch := range channels {
			out = append(out, ch.Id)
		}
		return out
	}

	// 1k/2k/4k 普通请求：2.6 apimart sun（优先级最高）→ nb3 kie → nb3 apimart → 2.6 kie sun → 2.6 apimart flare → 2.5 kie sun；
	// nb3 配 supergpt(507) 视为无效渠道被跳过。
	for _, res := range []string{"1k", "2k", "4k"} {
		assert.Equal(t, []int{503, 501, 502, 504, 505, 506}, ids(ImageJobRequest{Resolution: res, Size: "1:1"}), res)
	}

	// nb3 不支持的选项（mask / webp / size 2:1 / compression / 15 张参考图）跳过两个 nb3 渠道，其余顺序不变。
	fifteenRefs := make([]string, 15)
	for i := range fifteenRefs {
		fifteenRefs[i] = "https://example.test/ref.png"
	}
	for _, tc := range []struct {
		name string
		req  ImageJobRequest
		want []int
	}{
		{name: "mask", req: ImageJobRequest{Resolution: "2k", Size: "1:1", ImageURLs: []string{"https://example.test/ref.png"}, MaskURL: "https://example.test/mask.png"}, want: []int{503, 504, 505}},
		{name: "webp", req: ImageJobRequest{Resolution: "2k", Size: "1:1", OutputFormat: "webp"}, want: []int{503, 504, 505}},
		{name: "compression", req: ImageJobRequest{Resolution: "2k", Size: "1:1", OutputFormat: "jpeg", OutputCompression: common.GetPointer(80)}, want: []int{503, 504, 505}},
		{name: "size_2_1", req: ImageJobRequest{Resolution: "4k", Size: "2:1"}, want: []int{503, 504, 505}},
		{name: "15_refs", req: ImageJobRequest{Resolution: "1k", Size: "1:1", ImageURLs: fifteenRefs}, want: []int{503, 504, 505, 506}},
	} {
		got := ids(tc.req)
		assert.NotContains(t, got, 501, tc.name)
		assert.NotContains(t, got, 502, tc.name)
		assert.NotContains(t, got, 507, tc.name)
		assert.Equal(t, tc.want, got, tc.name)
	}

	// nb3 忽略 quality，不会因为带了 quality 被跳过。
	for _, quality := range []string{"low", "medium", "high", "xhigh", "max"} {
		assert.Equal(t, []int{503, 501, 502, 504, 505}, ids(ImageJobRequest{Resolution: "4k", Size: "1:1", Quality: quality}), quality)
	}

	// 14 张参考图仍在 nb3 支持范围内。
	assert.Equal(t, []int{503, 501, 502, 504, 505, 506}, ids(ImageJobRequest{Resolution: "1k", Size: "1:1", ImageURLs: fifteenRefs[:14]}))

	// ImageJobUpstreamModel 对 nb3 返回 "nano-banana-3"，不拼家族。
	nb3Ch := Channel{Setting: common.GetPointer(`{"twork_runtime":"image_async","twork_image_provider":"kie","twork_image_family":"sunburst","twork_image_version":"nano-banana-3"}`)}
	assert.Equal(t, "nano-banana-3", nb3Ch.ImageJobUpstreamModel("sunburst"))
	assert.Equal(t, "nano-banana-3", nb3Ch.ImageJobUpstreamModel("flare"))
}

// 复现生产 downloading 重试路径：认领后同秒内以相同字段续写租约，在未启用 clientFoundRows 的 MySQL 下
// 不能因未改动任何列被误判为租约失效；同时仍须拒绝错 owner、过期租约与终态任务。
func TestImageJobUpdateLeaseAllowsUnchangedValuesAndEnforcesLease(t *testing.T) {
	a, _ := imageJobFixture(t)
	ctx := context.Background()
	job, _, err := CreateImageJob(ctx, a.Id, ImageJobRequest{ClientRequestID: "downloading-unchanged", ClientSessionID: "s", Prompt: "杯子"})
	require.NoError(t, err)
	require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", job.ID).Updates(map[string]any{
		"status":           "downloading",
		"provider_task_id": "provider-task-1",
		"lease_owner":      "",
		"lease_until":      0,
		"next_poll_at":     0,
	}).Error)

	// 等到当前秒前 200ms，确保认领写入的 updated_at 与随后的同值更新稳定落在同一秒内。
	if ns := time.Now().Nanosecond(); ns > int(200*time.Millisecond) {
		time.Sleep(time.Second - time.Duration(ns) + 10*time.Millisecond)
	}

	claimed, err := ClaimImageJob(ctx, "worker-downloading", time.Now().Unix(), 180)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, job.ID, claimed.ID)
	require.Equal(t, "downloading", claimed.Status)
	require.Equal(t, "provider-task-1", claimed.ProviderTaskID)

	// 与 worker applyStatus 相同顺序：认领后写回相同的 status 与 provider_task_id。
	require.NoError(t, UpdateImageJobLease(ctx, claimed, map[string]any{"status": "downloading", "provider_task_id": "provider-task-1"}))
	assert.Equal(t, "downloading", claimed.Status)
	// 持有同一租约时再次同值续写也必须成功。
	require.NoError(t, UpdateImageJobLease(ctx, claimed, map[string]any{"status": "downloading", "provider_task_id": "provider-task-1"}))

	// 正常变更字段并回写 job.Status。
	require.NoError(t, UpdateImageJobLease(ctx, claimed, map[string]any{"status": "settling"}))
	assert.Equal(t, "settling", claimed.Status)
	var current ImageJob
	require.NoError(t, DB.First(&current, "id = ?", claimed.ID).Error)
	assert.Equal(t, "settling", current.Status)

	// 反例 1：租约 owner 不一致。
	wrongOwner := *claimed
	wrongOwner.LeaseOwner = "other-worker"
	assert.ErrorIs(t, UpdateImageJobLease(ctx, &wrongOwner, map[string]any{"status": "running"}), ErrImageJobLease)
	assert.Equal(t, "settling", wrongOwner.Status)

	// 反例 2：租约已过期（lease_until <= now）。
	require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", claimed.ID).Update("lease_until", time.Now().Unix()-1).Error)
	assert.ErrorIs(t, UpdateImageJobLease(ctx, claimed, map[string]any{"status": "running"}), ErrImageJobLease)
	assert.Equal(t, "settling", claimed.Status)

	// 反例 3：任务已终态时即便租约字段有效也不允许更新。
	for _, terminal := range []string{"succeeded", "failed", "canceled", "expired"} {
		require.NoError(t, DB.Model(&ImageJob{}).Where("id = ?", claimed.ID).Updates(map[string]any{
			"status":      terminal,
			"lease_owner": claimed.LeaseOwner,
			"lease_until": time.Now().Unix() + 180,
		}).Error)
		assert.ErrorIs(t, UpdateImageJobLease(ctx, claimed, map[string]any{"status": "running"}), ErrImageJobLease, terminal)
	}
	require.NoError(t, DB.First(&current, "id = ?", claimed.ID).Error)
	assert.Equal(t, "expired", current.Status)
}
