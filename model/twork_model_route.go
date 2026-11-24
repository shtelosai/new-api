package model

import (
	"context"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
)

// TworkRoutePolicy 是单次请求约束，不改变渠道配置或旧客户端的授权语义。
type TworkRoutePolicy struct {
	OMPVersion             string
	ModelRoute             bool
	ExcludeAnthropic       bool
	WireAPI                string
	PiCompatibilityVersion string
}

func (p TworkRoutePolicy) BlocksModelChannel(channel *Channel, modelName string) bool {
	if p.OMPVersion != "" {
		return false
	}
	// 4.0 的别名同样按公开模型 ID 判断，不豁免 Auto 或摘要。
	return p.ExcludeAnthropic && (channel.Type == constant.ChannelTypeAnthropic) != IsTworkClaudeModelName(modelName)
}

// IsTworkClaudeModelName 按公开模型 ID（最后一个「/」之后）判断是不是 Claude 模型，如 anthropic/claude-3.7-sonnet。
// 路由与缓存续期计费共用，两边口径一致。
func IsTworkClaudeModelName(modelName string) bool {
	name := strings.ToLower(strings.TrimSpace(modelName))
	name = name[strings.LastIndex(name, "/")+1:]
	return strings.HasPrefix(name, "claude-")
}

func (p TworkRoutePolicy) Allows(channel *Channel, modelName string) bool {
	if p.BlocksModelChannel(channel, modelName) {
		return false
	}
	if p.OMPVersion != "" {
		wire, err := channel.TworkOMPWireAPI()
		return err == nil && wire == p.WireAPI && channel.GetSetting().TworkDisplayMode != "submenu" &&
			dto.SupportsTworkOMPCompatibility(channel.TworkOMPProfile(), wire)
	}
	if !p.ModelRoute {
		return channel.AllowsLegacyRuntime()
	}
	wire, err := channel.TworkWireAPI()
	if err != nil || wire != p.WireAPI {
		return false
	}
	// 二级菜单只允许显式固定渠道，不能进入优先级、粘性或重试候选。
	if channel.GetSetting().TworkDisplayMode == "submenu" {
		return false
	}
	profile, present, err := common.CanonicalJSONStringField([]byte(*channel.Setting), "twork_pi_compatibility")
	return err == nil && (!present || profile != "") && dto.SupportsTworkPiCompatibility(profile, wire, p.PiCompatibilityVersion)
}

// 模型级选路每次直查正式授权和启用状态；缓存开关不会放宽候选范围。
// 过滤先于优先级和权重，粘性命中也必须在同一候选池内。
func GetTworkRoutedChannel(ctx context.Context, group, modelName string, tokenID int, requestPath string, policy TworkRoutePolicy, excluded map[int]struct{}, preferredID int) (*Channel, error) {
	if policy.ModelRoute && (tokenID <= 0 || modelName == "") {
		return nil, nil
	}
	db := DB.WithContext(ctx)
	abilityIDs := db.Model(&Ability{}).Select("channel_id").Where(&Ability{Group: group, Model: modelName, Enabled: true})
	query := db.Where("id IN (?) AND status = ?", abilityIDs, common.ChannelStatusEnabled)
	if policy.ModelRoute {
		grants := db.Model(&TokenModelChannel{}).Select("channel_id").Where("token_id = ? AND model_id = ?", tokenID, modelName)
		query = query.Where("id IN (?)", grants)
	}
	disabledNames := []string{modelName, strings.TrimSuffix(modelName, "-compact")}
	if requestPath == "/v1/responses/compact" {
		disabledNames = append(disabledNames, modelName+"-compact")
	}
	disabled := db.Model(&ChannelModelDisabled{}).Select("channel_id").Where("model IN ?", disabledNames)
	query = query.Where("id NOT IN (?)", disabled)
	var channels []*Channel
	if err := query.Order("priority DESC, id ASC").Find(&channels).Error; err != nil {
		return nil, err
	}
	var candidates []*Channel
	for _, channel := range channels {
		if _, failed := excluded[channel.Id]; failed || !policy.Allows(channel, modelName) {
			continue
		}
		declared := false
		for _, name := range strings.Split(channel.Models, ",") {
			if strings.TrimSpace(name) == modelName {
				declared = true
				break
			}
		}
		if !declared || (!policy.ModelRoute && !IsChannelAllowedForToken(tokenID, modelName, channel.Id)) {
			continue
		}
		if channel.Type == constant.ChannelTypeAdvancedCustom {
			config := channel.GetOtherSettings().AdvancedCustom
			if config == nil || !config.SupportsPathForModel(requestPath, modelName) {
				continue
			}
		}
		if channel.Id == preferredID && len(excluded) == 0 {
			return channel, nil
		}
		candidates = append(candidates, channel)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	highest := candidates[0].GetPriority()
	end := 0
	for end < len(candidates) && candidates[end].GetPriority() == highest {
		end++
	}
	return chooseChannelByWeight(candidates[:end])
}

// ModelHasConfiguredChannels 判断这个令牌/分组下该模型是否配过渠道（不管现在是否被禁用、冷却）。
// 一个都没配说明没授权或模型不存在，要给明确提示；配过但都不可用才算「繁忙」。
func ModelHasConfiguredChannels(group, modelName string, tokenID int, modelRoute bool) bool {
	if modelName == "" {
		return false
	}
	if modelRoute {
		// 只在选不出渠道时查一次库：授权缓存 30 秒才刷新，刚授权的令牌读缓存会误判成没授权。
		var granted int64
		if err := DB.Model(&TokenModelChannel{}).Where("token_id = ? AND model_id = ?", tokenID, modelName).Count(&granted).Error; err != nil {
			return true
		}
		return granted > 0
	}
	names := []string{modelName, ratio_setting.FormatMatchingModelName(modelName)}
	query := DB.Model(&Ability{}).Where("model IN ?", names)
	if group != "auto" {
		query = query.Where(&Ability{Group: group})
	}
	var count int64
	if err := query.Count(&count).Error; err != nil {
		return true
	}
	return count > 0
}
