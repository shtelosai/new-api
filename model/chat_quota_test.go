package model

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChatQuotaUsesLiveBalanceAndRollsBackBothAccounts(t *testing.T) {
	token, _ := imageJobAccountingFixture(t)
	// 旧队列的增量未落库前，不能直接按数据库余额预扣。
	require.NoError(t, DecreaseTokenQuota(token.Id, token.Key, 100))
	handled, _, err := TryReserveChatQuota(token.UserId, token.Id, token.Key, 200)
	require.NoError(t, err)
	require.False(t, handled)
	require.NoError(t, PrepareImageJobAccounting(context.Background(), token.Id))

	handled, remaining, err := TryReserveChatQuota(token.UserId, token.Id, token.Key, 1_000_000)
	require.True(t, handled)
	require.ErrorIs(t, err, ErrTaskRetryTokenQuota)
	assert.Equal(t, 999_900, remaining)
	_, _, err = TryReserveChatQuota(token.UserId, token.Id, "old-key", 200)
	require.ErrorIs(t, err, ErrTokenInvalid)

	require.NoError(t, DB.Model(&User{}).Where("id = ?", token.UserId).Update("quota", 150).Error)
	_, _, err = TryReserveChatQuota(token.UserId, token.Id, token.Key, 200)
	require.ErrorIs(t, err, ErrTaskRetryWalletQuota)
	handled, _, err = TryReserveChatQuota(token.UserId, token.Id, token.Key, 150)
	require.True(t, handled)
	require.NoError(t, err)
	batchUpdate()
	var user User
	require.NoError(t, DB.First(&user, token.UserId).Error)
	require.NoError(t, DB.First(token, token.Id).Error)
	assert.Zero(t, user.Quota)
	assert.Equal(t, 999_750, token.RemainQuota)
	assert.Equal(t, 250, token.UsedQuota)
}
