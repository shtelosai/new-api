package service

import (
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/pkg/billingexpr"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/service/relayconvert"
	"github.com/QuantumNous/new-api/types"
)

// TieredResultWrapper wraps billingexpr.TieredResult for use at the service layer.
type TieredResultWrapper = billingexpr.TieredResult

// BuildTieredTokenParams constructs billingexpr.TokenParams from a dto.Usage,
// normalizing P and C so they mean "tokens not separately priced by the
// expression". Sub-categories (cache, image, audio) are only subtracted
// when the expression references them via their own variable.
//
// GPT-format APIs report prompt_tokens / completion_tokens as totals that
// include all sub-categories (cache, image, audio). Claude-format APIs
// report them as text-only. This function normalizes to text-only when
// sub-categories are separately priced.
func BuildTieredTokenParams(usage *dto.Usage, isClaudeUsageSemantic bool, usedVars map[string]bool) billingexpr.TokenParams {
	p := float64(usage.PromptTokens)
	c := float64(usage.CompletionTokens)
	cr := float64(usage.PromptTokensDetails.CachedTokens)
	cc := float64(usage.PromptTokensDetails.CacheCreationTokensTotal())
	cc1h := float64(0)
	cc12h := float64(0)

	if usage.UsageSemantic == "anthropic" {
		split5m, split1h := relayconvert.NormalizeCacheCreationSplit(usage.PromptTokensDetails.CacheCreationTokensTotal(), usage.ClaudeCacheCreation5mTokens, usage.ClaudeCacheCreation1hTokens)
		cc, cc1h = float64(split5m), float64(split1h)
	}

	img := float64(usage.PromptTokensDetails.ImageTokens)
	ai := float64(usage.PromptTokensDetails.AudioTokens)
	imgO := float64(usage.CompletionTokenDetails.ImageTokens)
	ao := float64(usage.CompletionTokenDetails.AudioTokens)

	// len = total input context length for tier condition evaluation.
	// Non-Claude: prompt_tokens already includes everything.
	// Claude: input_tokens is text-only, so add cache read + cache creation.
	inputLen := p
	if isClaudeUsageSemantic {
		inputLen = p + cr + cc + cc1h
	}

	if isClaudeUsageSemantic {
		if !usedVars["cr"] {
			p += cr
		}
		if !usedVars["cc1h"] {
			cc += cc1h * types.ClaudeCacheCreation1hMultiplier
			cc1h = 0
		}
		if !usedVars["cc"] {
			p += cc
			cc = 0
		}
	} else {
		if usedVars["cr"] {
			p -= cr
		}
		cc12h = float64(usage.PromptTokensDetails.CacheWrite12hTokens())
		cc -= cc12h
		ccTokens := cc
		if usedVars["cc12h"] {
			p -= cc12h
		} else {
			ccTokens += cc12h
			cc += cc12h * types.OpenAICacheCreation12hMultiplier
			cc12h = 0
		}
		if usedVars["cc"] {
			p -= ccTokens
		} else {
			p += cc - ccTokens
			cc = 0
		}
		if usedVars["cc1h"] {
			p -= cc1h
		}
		if usedVars["img"] {
			p -= img
		}
		if usedVars["ai"] {
			p -= ai
		}
		if usedVars["img_o"] {
			c -= imgO
		}
		if usedVars["ao"] {
			c -= ao
		}
	}

	// OpenAI cache-write usage reports unadjusted prefix counts, so cr + cc can
	// exceed the prompt and drive the remainder negative. Clamp at zero.
	if p < 0 {
		p = 0
	}
	if c < 0 {
		c = 0
	}

	return billingexpr.TokenParams{
		P:     p,
		C:     c,
		Len:   inputLen,
		CR:    cr,
		CC:    cc,
		CC1h:  cc1h,
		CC12h: cc12h,
		Img:   img,
		ImgO:  imgO,
		AI:    ai,
		AO:    ao,
	}
}

// TryTieredSettle checks if the request uses tiered_expr billing and, if so,
// computes the actual quota using the frozen BillingSnapshot. Returns:
//   - ok=true, quota, result  when tiered billing applies
//   - ok=false, 0, nil        when it doesn't (caller should fall through to existing logic)
func TryTieredSettle(relayInfo *relaycommon.RelayInfo, params billingexpr.TokenParams) (ok bool, quota int, result *billingexpr.TieredResult) {
	snap := relayInfo.TieredBillingSnapshot
	if snap == nil || snap.BillingMode != "tiered_expr" {
		return false, 0, nil
	}

	requestInput := billingexpr.RequestInput{}
	if relayInfo.BillingRequestInput != nil {
		requestInput = *relayInfo.BillingRequestInput
	}

	tr, err := billingexpr.ComputeTieredQuotaWithRequest(snap, params, requestInput)
	if err != nil {
		return true, snap.EstimatedQuotaAfterGroup, nil
	}

	// Surface any int32 saturation from settlement onto RelayInfo so the
	// consume log records it under admin_info, regardless of which caller
	// (text, audio, WSS) consumes the returned quota. First non-nil wins.
	noteQuotaClamp(relayInfo, tr.Clamp)

	return true, tr.ActualQuotaAfterGroup, &tr
}

// cacheReadFreeTieredTokens 缓存续期请求的分档计费参数：从用量里拿掉缓存读取再重建，缓存读取不再折进输入或单独计价；
// 分档判断仍按原始上下文长度（len），档位不因免掉缓存读取而变。
func cacheReadFreeTieredTokens(usage *dto.Usage, isClaudeUsageSemantic bool, usedVars map[string]bool, original billingexpr.TokenParams) billingexpr.TokenParams {
	if usage == nil || usage.PromptTokensDetails.CachedTokens <= 0 {
		return original
	}
	free := *usage
	if !isClaudeUsageSemantic {
		// 非 Claude 口径的 prompt_tokens 含缓存读取，一并扣掉。
		free.PromptTokens -= usage.PromptTokensDetails.CachedTokens
		if free.PromptTokens < 0 {
			free.PromptTokens = 0
		}
	}
	free.PromptTokensDetails.CachedTokens = 0
	params := BuildTieredTokenParams(&free, isClaudeUsageSemantic, usedVars)
	params.Len = original.Len
	return params
}
