package middleware

import (
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
)

var tworkVersionPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-((?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(?:\.(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$`)
var tworkChannelIDPattern = regexp.MustCompile(`^[1-9][0-9]*$`)

// parseTworkChannelRoute 只识别选择意图；实际权限必须由持久化授权记录决定。
func parseTworkChannelRoute(request *http.Request) (int, bool, error) {
	values, present := request.Header[http.CanonicalHeaderKey("X-Twork-Channel-Id")]
	if !present {
		return 0, false, nil
	}
	invalid := errors.New("显式渠道请求需要有效渠道 ID、匹配的 model-routes 能力和至少 4.0.0 的正式客户端版本")
	if len(values) != 1 || !tworkChannelIDPattern.MatchString(values[0]) {
		return 0, true, invalid
	}
	id, err := strconv.Atoi(values[0])
	if err != nil {
		return 0, true, invalid
	}
	if request.URL.Path != "/v1/responses" && request.URL.Path != "/v1/responses/compact" && request.URL.Path != "/v1/chat/completions" && !(request.URL.Path == "/v1/messages" && request.Header.Get("X-Twork-Agent-Runtime") == "omp") {
		return 0, true, invalid
	}
	versions := request.Header.Values("X-Twork-Client-Version")
	if len(versions) != 1 {
		return 0, true, invalid
	}
	version := tworkVersionPattern.FindStringSubmatch(versions[0])
	if version == nil {
		return 0, true, invalid
	}
	if len(version[1]) == 1 && version[1] < "4" {
		return 0, true, invalid
	}
	if version[4] != "" {
		return 0, true, invalid
	}
	routeVersion := tworkRouteCapabilityVersion(request)
	if routeVersion == 0 || (request.URL.Path == "/v1/chat/completions" && routeVersion < 2) {
		return 0, true, invalid
	}
	return id, true, nil
}

func tworkRouteCapabilityVersion(request *http.Request) int {
	version := 0
	for _, capability := range strings.Split(strings.Join(request.Header.Values("X-Twork-Client-Capabilities"), ","), ",") {
		switch strings.TrimSpace(capability) {
		case "model-routes-v4":
			return 4
		case "model-routes-v3":
			if version < 3 {
				version = 3
			}
		case "model-routes-v2":
			if version < 2 {
				version = 2
			}
		case "model-routes-v1":
			if version < 1 {
				version = 1
			}
		}
	}
	return version
}

func parseTworkModelRoute(request *http.Request) (model.TworkRoutePolicy, error) {
	policy := model.TworkRoutePolicy{PiCompatibilityVersion: "0.85.1"}
	piVersions := request.Header.Values("X-Twork-Pi-Compatibility-Version")
	if len(piVersions) == 1 && (piVersions[0] == "1.0.0" || piVersions[0] == "1.1.0") {
		policy.PiCompatibilityVersion = piVersions[0]
	}
	versions := request.Header.Values("X-Twork-Client-Version")
	if len(versions) == 1 {
		version := tworkVersionPattern.FindStringSubmatch(versions[0])
		policy.ExcludeAnthropic = version != nil && version[4] == "" && (len(version[1]) > 1 || version[1] >= "4")
	}
	if request.Header.Get("X-Twork-Agent-Runtime") == "omp" || len(request.Header.Values("X-Twork-Omp-Version")) > 0 || tworkRouteCapabilityVersion(request) == 4 {
		return parseTworkOMPRoute(request, policy.ExcludeAnthropic)
	}
	modes, present := request.Header[http.CanonicalHeaderKey("X-Twork-Route-Mode")]
	if !present {
		return policy, nil
	}
	invalid := errors.New("模型级请求需要 4.0.0 正式版、model-routes-v3、Pi 与匹配的协议，且不能指定渠道")
	_, pinned := request.Header[http.CanonicalHeaderKey("X-Twork-Channel-Id")]
	runtimes := request.Header.Values("X-Twork-Agent-Runtime")
	wires := request.Header.Values("X-Twork-Wire-Api")
	if len(modes) != 1 || modes[0] != "model" || pinned || !policy.ExcludeAnthropic || tworkRouteCapabilityVersion(request) < 3 ||
		len(runtimes) != 1 || runtimes[0] != "pi" || len(wires) != 1 {
		return policy, invalid
	}
	wire := wires[0]
	if !((wire == "responses" && (request.URL.Path == "/v1/responses" || request.URL.Path == "/v1/responses/compact")) ||
		(wire == "chat_completions" && request.URL.Path == "/v1/chat/completions")) {
		return policy, invalid
	}
	policy.ModelRoute, policy.WireAPI = true, wire
	return policy, nil
}

// 配置与请求协议必须一致；v1 客户端不能借旧请求格式进入 Pi 渠道。
func tworkChannelSupportsProtocol(request *http.Request, channel *model.Channel) bool {
	if request.Header.Get("X-Twork-Agent-Runtime") == "omp" {
		policy, err := parseTworkModelRoute(request)
		wire, wireErr := channel.TworkOMPWireAPI()
		return err == nil && wireErr == nil && policy.OMPVersion != "" && wire == policy.WireAPI &&
			dto.SupportsTworkOMPCompatibility(channel.TworkOMPProfile(), wire)
	}
	runtime, err := channel.TworkRuntime()
	if err != nil || runtime == "omp" || (runtime == "pi" && tworkRouteCapabilityVersion(request) < 2) {
		return false
	}
	wire, err := channel.TworkWireAPI()
	if err != nil {
		return false
	}
	switch wire {
	case "responses":
		return request.URL.Path == "/v1/responses" || request.URL.Path == "/v1/responses/compact"
	case "chat_completions":
		return request.URL.Path == "/v1/chat/completions"
	default:
		return false
	}
}

// OMP v4 同时绑定引擎、SDK 快照、协议及选路方式，任何不完整声明都拒绝。
func parseTworkOMPRoute(request *http.Request, formal bool) (model.TworkRoutePolicy, error) {
	invalid := errors.New("OMP 请求需要匹配的 v4 能力、SDK 版本、协议和唯一选路方式")
	empty := model.TworkRoutePolicy{}
	single := func(name, expected string) bool {
		values := request.Header.Values(name)
		return len(values) == 1 && values[0] == expected
	}
	wires := request.Header.Values("X-Twork-Wire-Api")
	if !formal || len(request.Header.Values("X-Twork-Client-Capabilities")) != 1 || tworkRouteCapabilityVersion(request) != 4 || !single("X-Twork-Agent-Runtime", "omp") ||
		len(request.Header.Values("X-Twork-Omp-Version")) != 1 || !dto.ValidTworkOMPVersion(request.Header.Get("X-Twork-Omp-Version")) || len(wires) != 1 {
		return empty, invalid
	}
	wire := wires[0]
	paths := map[string]string{"anthropic-messages": "/v1/messages", "responses": "/v1/responses", "chat-completions": "/v1/chat/completions"}
	if paths[wire] == "" || paths[wire] != request.URL.Path {
		return empty, invalid
	}
	_, pinned := request.Header[http.CanonicalHeaderKey("X-Twork-Channel-Id")]
	modes := request.Header.Values("X-Twork-Route-Mode")
	if (pinned && len(modes) != 0) || (!pinned && !single("X-Twork-Route-Mode", "model")) {
		return empty, invalid
	}
	return model.TworkRoutePolicy{OMPVersion: request.Header.Get("X-Twork-Omp-Version"), ModelRoute: !pinned, WireAPI: wire}, nil
}

// externalTworkOMPWires 是外部工具直接调用时请求路径对应的 OMP 协议。
var externalTworkOMPWires = map[string]string{
	"/v1/messages":         "anthropic-messages",
	"/v1/chat/completions": "chat-completions",
	"/v1/responses":        "responses",
}

// externalTworkOMPRoute 让外部工具（Claude Code、OpenAI SDK 等）拿用户令牌直接调用时也能用到只挂在 OMP 渠道上的模型。
// 只在请求完全没带 X-Twork-* 头、而且旧版选路找不到渠道时生效：按请求路径对应的协议走与桌面端相同的 OMP 模型级选路，
// 授权（token_model_channels）、渠道与计费都和桌面端一致；旧版能选到渠道的请求一律不变。
// 不带思考档位头，客户端自己的思考参数原样保留。
func externalTworkOMPRoute(c *gin.Context, modelName string) (model.TworkRoutePolicy, bool) {
	request := c.Request
	wire := externalTworkOMPWires[request.URL.Path]
	tokenID := c.GetInt(string(constant.ContextKeyTokenId))
	group := common.GetContextKeyString(c, constant.ContextKeyUsingGroup)
	if wire == "" || modelName == "" || tokenID <= 0 || group == "" || group == "auto" {
		return model.TworkRoutePolicy{}, false
	}
	for name := range request.Header {
		if strings.HasPrefix(strings.ToLower(name), "x-twork-") {
			return model.TworkRoutePolicy{}, false
		}
	}
	if legacy, err := model.GetRandomSatisfiedChannelExcluding(group, modelName, 0, request.URL.Path, tokenID, nil, model.TworkRoutePolicy{}); err != nil || legacy != nil {
		return model.TworkRoutePolicy{}, false
	}
	// 旧版的通配模型可能只通过亲和命中。仅在绑定仍符合旧版选路条件时让路，
	// 上一轮成功写入的 OMP 绑定和失效绑定都应继续走下方的实时授权校验。
	if id, found := service.GetPreferredChannelByAffinity(c, modelName, group); found {
		preferred, err := model.CacheGetChannel(id)
		if err == nil && preferred != nil && preferred.Status == common.ChannelStatusEnabled && preferred.AllowsLegacyRuntime() &&
			channelSupportsRequestPath(preferred, request.URL.Path, modelName) &&
			model.IsChannelEnabledForGroupModel(group, modelName, id) && model.IsChannelAllowedForToken(tokenID, modelName, id) {
			return model.TworkRoutePolicy{}, false
		}
	}
	policy := model.TworkRoutePolicy{OMPVersion: dto.TworkOMPSnapshotVersion(), ModelRoute: true, WireAPI: wire}
	channel, err := model.GetTworkRoutedChannel(request.Context(), group, modelName, tokenID, request.URL.Path, policy, nil, 0)
	if err != nil || channel == nil {
		return model.TworkRoutePolicy{}, false
	}
	return policy, true
}
