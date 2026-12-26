package model

import (
	"errors"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

// TryReserveChatQuota 实时计费时仅在短事务内锁令牌和钱包，不持锁等待上游。
// 旧队列尚有未写入数据库的增量，返回 handled=false 让调用方沿用原计费路径。
func TryReserveChatQuota(userID, tokenID int, tokenKey string, amount int) (handled bool, remaining int, err error) {
	if userID <= 0 || tokenID <= 0 || tokenKey == "" || amount <= 0 {
		return true, 0, errors.New("对话预扣参数无效")
	}
	imageJobAccounting.RLock()
	defer imageJobAccounting.RUnlock()
	tokenDirect, err := imageJobTokenAccountingMode(tokenID)
	if err != nil {
		return true, 0, err
	}
	walletDirect, err := imageJobUserAccountingMode(userID)
	if err != nil {
		return true, 0, err
	}
	if (!tokenDirect || !walletDirect) && (common.BatchUpdateEnabled || common.RedisEnabled) {
		return false, 0, nil
	}

	// 与额度同步和图片任务一样先锁令牌。用同一次读取得到报错所需的余额，避免并发退款改变提示。
	err = DB.Transaction(func(tx *gorm.DB) error {
		var token Token
		if err := lockForUpdate(tx).Select("id", commonKeyCol, "status", "expired_time", "unlimited_quota", "remain_quota").
			Where("user_id = ?", userID).First(&token, tokenID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrTokenInvalid
			}
			return err
		}
		if token.Key != tokenKey || token.Status != common.TokenStatusEnabled || (token.ExpiredTime != -1 && token.ExpiredTime < common.GetTimestamp()) {
			return ErrTokenInvalid
		}
		remaining = token.RemainQuota
		if err := reserveTokenQuotaTx(tx, tokenID, amount, token.UnlimitedQuota); err != nil {
			return err
		}
		return reserveWalletQuotaTx(tx, userID, amount)
	})
	return true, remaining, err
}
