package common

import (
	"net/http"
	"regexp"
	"strings"

	"github.com/gin-gonic/gin"
)

const TworkUsageContextKey = "twork_usage"

// TworkAuxCacheKeepalive 客户端在回合结束后为保住 Claude 提示缓存发的续期请求（重放上一次请求、只要 1 个输出）。
const TworkAuxCacheKeepalive = "cache_keepalive"

// TworkUsage identifies a client reply or auxiliary operation, never its content.
type TworkUsage struct {
	Turn    string `json:"twork_turn,omitempty"`
	Session string `json:"twork_session,omitempty"`
	Aux     string `json:"twork_aux,omitempty"`
	// TurnHeaderPresent 请求带了 X-Twork-Turn（不论是否合法）：这种请求不按缓存续期免读。
	TurnHeaderPresent bool `json:"-"`
}

var tworkUsageHashPattern = regexp.MustCompile(`^[a-f0-9]{32}$`)

func ParseTworkUsageHeaders(header http.Header) TworkUsage {
	var usage TworkUsage
	for _, value := range header.Values("X-Twork-Turn") {
		if strings.TrimSpace(value) != "" {
			usage.TurnHeaderPresent = true
		}
	}
	for name, target := range map[string]*string{"X-Twork-Turn": &usage.Turn, "X-Twork-Session": &usage.Session} {
		values := header.Values(name)
		if len(values) == 1 && tworkUsageHashPattern.MatchString(values[0]) {
			*target = values[0]
		}
	}
	if values := header.Values("X-Twork-Aux"); usage.Turn == "" && len(values) == 1 {
		switch values[0] {
		case "title", "composer_prediction", "memory", "prompt_enhance", "role_prompt", "one_shot", "kb_import", "avatar", "minutes", "group_chat", "lingshi", TworkAuxCacheKeepalive:
			usage.Aux = values[0]
		}
	}
	return usage
}

func GetTworkUsage(c *gin.Context) TworkUsage {
	if c == nil {
		return TworkUsage{}
	}
	value, _ := c.Get(TworkUsageContextKey)
	usage, _ := value.(TworkUsage)
	return usage
}

// AddToOther preserves existing billing metadata and omits absent client tags.
func (usage TworkUsage) AddToOther(other map[string]interface{}) map[string]interface{} {
	if usage.Session == "" && usage.Aux == "" {
		return other
	}
	if other == nil {
		other = make(map[string]interface{})
	}
	if usage.Session != "" {
		other["twork_session"] = usage.Session
	}
	if usage.Aux != "" {
		other["twork_aux"] = usage.Aux
	}
	return other
}

// CacheReadFree 缓存续期请求不收「缓存读取」那部分费用（2026-11-24 负责人定：只免缓存读取，未缓存输入、缓存写入与输出照常扣）。
// 必须同时带合法的会话号；回合请求（带 X-Twork-Turn）不会被解析成辅助请求，冒充者也只能白读自己已付过写入的缓存。
func (usage TworkUsage) CacheReadFree() bool {
	return usage.Aux == TworkAuxCacheKeepalive && usage.Session != "" && !usage.TurnHeaderPresent
}
