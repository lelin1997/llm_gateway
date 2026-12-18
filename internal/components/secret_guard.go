package components

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

const (
	SecretGuardType = "secret_guard"

	SecretGuardModeCustomHTTP       = "custom_http"
	SecretGuardModeOpenAICompatible = "openai_compatible"

	defaultSecretGuardSystemPrompt = `You are a strict DLP and safety classifier. Inspect the user content for leaked secrets, credentials, or policy violations. Reply ONLY with a JSON object: {"action":"allow"|"block","reason":"short reason"}.`
)

// SecretGuard integrates with an external SecretGuard inspection service or OpenAI-compatible safety LLM at H02 and H11.
// It fails closed when unavailable and reuses H02 results in H11 ONLY if content & policy version did not change.
type SecretGuard struct {
	id            string
	mode          string
	model         string
	systemPrompt  string
	endpointURL   string
	policyVersion string
	timeout       time.Duration
	failClosed    bool
	allowPrivate  bool
	credentialRef string
	deps          kernel.ComponentDeps
}

func SecretGuardDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        SecretGuardType,
		Version:     "1.1.0",
		Description: "外部敏感信息检测 (DLP)，调用受信外部安全模型或检测服务拦截敏感数据外泄，并执行 H02→H11 篡改复核",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "mode", Type: core.FieldString, Default: SecretGuardModeCustomHTTP, Enum: []string{SecretGuardModeCustomHTTP, SecretGuardModeOpenAICompatible}, Description: "检测协议模式：自定义 DLP HTTP 接口或 OpenAI 兼容安全审查模型"},
				{Name: "endpoint_url", Type: core.FieldString, Required: true, Description: "外部检测 HTTP 接口或 OpenAI 兼容对话接口地址"},
				{Name: "model", Type: core.FieldString, Default: "", Description: "外部安全审查模型名称（如 llama-guard-3、qwen-guard，仅 openai_compatible 模式必填）"},
				{Name: "credential_ref", Type: core.FieldString, Default: "", Description: "加密凭证引用名（由安全传输层自动注入 Bearer Token）"},
				{Name: "system_prompt", Type: core.FieldString, Default: defaultSecretGuardSystemPrompt, Description: "openai_compatible 模式使用的安全分类提示词"},
				{Name: "policy_version", Type: core.FieldString, Default: "v1", Description: "敏感信息检测策略版本"},
				{Name: "timeout_ms", Type: core.FieldInt, Default: 2000, Min: core.PtrFloat64(50), Max: core.PtrFloat64(30000), Description: "单次外部检测超时时间（毫秒）"},
				{Name: "fail_closed", Type: core.FieldBool, Default: true, Description: "检测服务不可用或返回异常时严格拒绝请求 (fail-closed)"},
				{Name: "allow_private", Type: core.FieldBool, Default: false, Description: "是否允许访问已授权的内网或回环检测服务"},
			},
		},
		MountedHooks: []core.HookID{core.H02OnRequestReady, core.H11OnUpstreamRequestReady},
	}
}

func NewSecretGuard(id string, cfg map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	mode, _ := cfg["mode"].(string)
	if mode == "" {
		mode = SecretGuardModeCustomHTTP
	}
	if mode != SecretGuardModeCustomHTTP && mode != SecretGuardModeOpenAICompatible {
		return nil, fmt.Errorf("secret_guard %q: unsupported mode %q", id, mode)
	}
	model, _ := cfg["model"].(string)
	model = strings.TrimSpace(model)
	if mode == SecretGuardModeOpenAICompatible && model == "" {
		return nil, fmt.Errorf("secret_guard %q: model is required when mode is %s", id, SecretGuardModeOpenAICompatible)
	}
	sysPrompt, _ := cfg["system_prompt"].(string)
	if strings.TrimSpace(sysPrompt) == "" {
		sysPrompt = defaultSecretGuardSystemPrompt
	}

	ep, _ := cfg["endpoint_url"].(string)
	pv, _ := cfg["policy_version"].(string)
	if pv == "" {
		pv = "v1"
	}
	tms, _ := cfg["timeout_ms"].(int)
	if tms <= 0 {
		tms = 2000
	}
	fc, _ := cfg["fail_closed"].(bool)
	ap, _ := cfg["allow_private"].(bool)
	cref, _ := cfg["credential_ref"].(string)

	return &SecretGuard{
		id:            id,
		mode:          mode,
		model:         model,
		systemPrompt:  sysPrompt,
		endpointURL:   ep,
		policyVersion: pv,
		timeout:       time.Duration(tms) * time.Millisecond,
		failClosed:    fc,
		allowPrivate:  ap,
		credentialRef: cref,
		deps:          deps,
	}, nil
}

func (s *SecretGuard) Descriptor() core.ComponentDescriptor {
	return SecretGuardDescriptor()
}

func (s *SecretGuard) Register(r kernel.Registrar) {
	r.OnRequestReady(s.onRequestReady)
	r.OnUpstreamRequestReady(s.onUpstreamRequestReady)
}

type secretGuardState struct {
	logicalRev    int64
	nativeRev     int64
	policyVersion string
	allowed       bool
}

func (s *SecretGuard) onRequestReady(rctx *kernel.RequestContext) kernel.Action {
	req := rctx.LogicalRequest()
	if req == nil {
		return kernel.Continue()
	}
	var sb strings.Builder
	for _, m := range req.Messages {
		sb.WriteString(m.Role)
		sb.WriteString(": ")
		sb.WriteString(fmt.Sprintf("%v\n", m.Content))
	}
	act := s.inspect(rctx.Context(), rctx.RequestID(), rctx.Identity().TenantID, sb.String())
	if act.Kind != kernel.ActionContinue {
		return act
	}
	lRev, nRev := rctx.ContentRevisions()
	rctx.ComponentState(s.id)["check"] = secretGuardState{
		logicalRev:    lRev,
		nativeRev:     nRev,
		policyVersion: s.policyVersion,
		allowed:       true,
	}
	return kernel.Continue()
}

func (s *SecretGuard) onUpstreamRequestReady(actx *kernel.AttemptContext) kernel.Action {
	rctx := actx.Request()
	lRev, nRev := rctx.ContentRevisions()
	if st, ok := rctx.ComponentState(s.id)["check"].(secretGuardState); ok {
		if st.allowed && st.logicalRev == lRev && st.nativeRev == nRev && st.policyVersion == s.policyVersion {
			// Reuse H02 inspection result because neither logical content, native body, nor policy changed!
			if s.deps.Metrics != nil {
				s.deps.Metrics.IncCounter("secret_guard_reused_total", map[string]string{"component": s.id}, 1)
			}
			return kernel.Continue()
		}
	}

	// Content or policy changed (e.g. H11 mutated body) -> must re-inspect final native body!
	nativeReq, err := actx.NativeRequest()
	if err != nil {
		return kernel.Reject(err)
	}
	act := s.inspect(rctx.Context(), rctx.RequestID(), rctx.Identity().TenantID, string(nativeReq.Body))
	if act.Kind != kernel.ActionContinue {
		return act
	}
	rctx.ComponentState(s.id)["check"] = secretGuardState{
		logicalRev:    lRev,
		nativeRev:     nRev,
		policyVersion: s.policyVersion,
		allowed:       true,
	}
	return kernel.Continue()
}

func (s *SecretGuard) inspect(ctx context.Context, reqID, tenantID, content string) kernel.Action {
	if s.deps.AuxClient == nil {
		if s.failClosed {
			return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "secret_guard transport unavailable (fail closed)", false).WithRequestID(reqID))
		}
		return kernel.Continue()
	}

	var payload []byte
	if s.mode == SecretGuardModeOpenAICompatible {
		payload, _ = json.Marshal(map[string]any{
			"model":       s.model,
			"temperature": 0,
			"messages": []map[string]string{
				{"role": "system", "content": s.systemPrompt},
				{"role": "user", "content": fmt.Sprintf("[policy_version=%s]\n%s", s.policyVersion, content)},
			},
		})
	} else {
		payload, _ = json.Marshal(map[string]any{
			"policy_version": s.policyVersion,
			"content":        content,
		})
	}
	hdrs := make(http.Header)
	hdrs.Set("Content-Type", "application/json")

	status, body, err := s.deps.AuxClient.Do(ctx, core.AuxiliaryHTTPRequest{
		TenantID:               tenantID,
		Method:                 http.MethodPost,
		URL:                    s.endpointURL,
		Headers:                hdrs,
		Body:                   payload,
		Timeout:                s.timeout,
		CredentialRef:          s.credentialRef,
		AllowPrivateAuthorized: s.allowPrivate,
	})
	if s.deps.Metrics != nil {
		s.deps.Metrics.IncCounter("secret_guard_calls_total", map[string]string{"component": s.id}, 1)
	}
	if err != nil || status < 200 || status >= 300 {
		if s.failClosed {
			return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "secret_guard service unavailable (fail closed)", false).WithRequestID(reqID))
		}
		return kernel.Continue()
	}

	verdictBytes := body
	if s.mode == SecretGuardModeOpenAICompatible {
		var oaResp struct {
			Choices []struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			} `json:"choices"`
		}
		if jerr := json.Unmarshal(body, &oaResp); jerr != nil || len(oaResp.Choices) == 0 {
			if s.failClosed {
				return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "invalid OpenAI-compatible secret_guard response (fail closed)", false).WithRequestID(reqID))
			}
			return kernel.Continue()
		}
		verdictBytes = []byte(extractJSONObject(oaResp.Choices[0].Message.Content))
	}

	var resp struct {
		Action string `json:"action"`
		Reason string `json:"reason"`
	}
	if jerr := json.Unmarshal(verdictBytes, &resp); jerr != nil || (resp.Action != "allow" && resp.Action != "block") {
		if s.failClosed {
			return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "invalid secret_guard response (fail closed)", false).WithRequestID(reqID))
		}
		return kernel.Continue()
	}
	if resp.Action == "block" {
		msg := "blocked by SecretGuard"
		if resp.Reason != "" {
			msg = "blocked by SecretGuard: " + core.RedactSecrets(resp.Reason)
		}
		return kernel.Reject(core.NewError(core.CodePolicyViolation, core.SourceComponent, msg, false).WithRequestID(reqID))
	}
	return kernel.Continue()
}

func extractJSONObject(raw string) string {
	s := strings.TrimSpace(raw)
	if start := strings.IndexByte(s, '{'); start >= 0 {
		if end := strings.LastIndexByte(s, '}'); end > start {
			return s[start : end+1]
		}
	}
	return s
}
