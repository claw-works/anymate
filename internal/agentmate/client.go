// Package agentmate 是 agentmate（共享的 memory/skills/knowledge 服务，
// github.com/claw-works/agentmate，独立部署）的 REST 客户端。
//
// 只覆盖 anymate agent loop 实际需要的两个操作：
//   - PackContext：会话开始时聚合 memory/skill/knowledge 三层证据，渲染成
//     一段可以直接塞进 system prompt 的文本（POST /api/context/pack）。
//   - RecordSessionEvent：会话正常结束后记一条事件，落 event 不落 entry——
//     entry 的抽取/置信度判断属于 agentmate 自己的职责，anymate 不越界代它
//     判断什么值得沉淀成记忆（POST /api/memory/events）。
//
// 不做重试、不做熔断：agentmate 不可用时两个方法都返回 error，调用方
// （gateway 层）decide 是否降级为"跳过，继续对话"——见各调用点注释。这里
// 保持薄，符合 README 里"本项目只作为 agentmate 的 REST/MCP 消费者，不做
// 特殊耦合"的既定设计决策。
package agentmate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client 是 agentmate REST API 的最小客户端。零值不可用，用 New 构造。
type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

// New 构造一个 Client。baseURL 形如
// "https://agentmate.abig.fun:26443"（不带尾部斜杠也可以，内部会规整）。
// apiKey 通过 x-api-key 头传递（agentmate 的 auth.Middleware 支持
// x-api-key / Authorization: Bearer 两种，这里固定用前者，更直观、不与
// JWT 场景混淆）。
//
// baseURL 或 apiKey 为空时返回 nil——调用方应该把这当作"agentmate 未配置"
// 的信号，跳过对接而不是拿着一个残废 client 去发请求必错。
func New(baseURL, apiKey string) *Client {
	baseURL = strings.TrimSuffix(strings.TrimSpace(baseURL), "/")
	apiKey = strings.TrimSpace(apiKey)
	if baseURL == "" || apiKey == "" {
		return nil
	}
	return &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
		httpClient: &http.Client{
			// context.pack 会做多次内部检索（skill+knowledge+memory 三层
			// retrieval），比单纯的 CRUD 慢；30s 留够余量，同时不会在
			// agentmate 卡死时无限期拖住 anymate 的会话创建路径。
			Timeout: 30 * time.Second,
		},
	}
}

// packRequest / packResponse 只声明本客户端实际读写的字段，不是
// agentmate PackRequest/PackResponse 的完整镜像——多出来的字段
// （knowledge_domain 等）当前用不上，加了也只会平白多一处要保持同步的
// 复制品。
type packRequest struct {
	Task      string `json:"task"`
	SessionID string `json:"session_id,omitempty"`
	Render    bool   `json:"render"`
}

type packResponse struct {
	Rendered string   `json:"rendered,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
}

// PackContext 调 POST /api/context/pack，返回聚合后的纯文本 pack
// （PackResponse.Rendered）。task 是会话的目标/首条用户消息，同时充当每层
// 检索的默认 query——传空字符串会导致检索退化成"最近的东西"，调用方应该
// 尽量传入真实文本。
//
// 返回的 warnings（比如某层未配置、pinned skill 不存在）不当作错误，只
// 原样拼进返回文本供调用方自行决定是否记录/展示，因为 agentmate 自己的
// 设计原则就是"部分上下文好于没有上下文，但绝不静默"——这里不代它二次
// 静默掉。
func (c *Client) PackContext(ctx context.Context, task, sessionID string) (rendered string, err error) {
	if c == nil {
		return "", fmt.Errorf("agentmate: client not configured")
	}

	body, err := json.Marshal(packRequest{Task: task, SessionID: sessionID, Render: true})
	if err != nil {
		return "", fmt.Errorf("agentmate: encode pack request: %w", err)
	}

	var resp packResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/context/pack", body, &resp); err != nil {
		return "", err
	}

	if len(resp.Warnings) > 0 {
		return resp.Rendered + "\n\n[agentmate warnings: " + strings.Join(resp.Warnings, "; ") + "]", nil
	}
	return resp.Rendered, nil
}

// recordEventRequest 镜像 agentmate internal/memory.RecordEventRequest
// 里本客户端会填的字段。ScopeType/ScopeKey 固定用 "session"/sessionID——
// anymate 目前没有账号内的更细粒度概念（用户/项目等），会话是唯一自然的
// 划分单位。
//
// EventType 固定为 "outcome"：agentmate 的 event_type 是服务端校验的
// 封闭枚举（action/attempt/checkpoint/correction/decision/goal/issue/
// note/observation/outcome，见 memory.validEventTypes），"一轮对话产出了
// 结果"语义上最贴近 outcome，不能自造一个不在枚举里的值（会被 400 拒绝）。
type recordEventRequest struct {
	ScopeType      string         `json:"scope_type"`
	ScopeKey       string         `json:"scope_key"`
	SessionID      string         `json:"session_id"`
	EventType      string         `json:"event_type"`
	Payload        map[string]any `json:"payload"`
	SourceType     string         `json:"source_type"`
	SourceID       string         `json:"source_id"`
	IdempotencyKey string         `json:"idempotency_key"`
}

// RecordSessionEvent 调 POST /api/memory/events，记一条 event_type="outcome"
// 的事件。payload 是调用方拼好的任意结构（比如本轮的 finalContent 摘要），
// 原样透传，不在这一层加工。
//
// 只落 event，不落 entry：entry 代表"这值得记住"的判断，agentmate 的
// extraction/confidence 逻辑应该基于事件流自己决定要不要提炼成 entry，
// anymate 不替它下这个判断。
//
// idempotency_key 由 sessionID + payload 内容的 sha256 派生：agentmate 的
// 契约是"重试必须复用同一个 key 且内容不变，内容变了要换新 key"（见
// validateEventRequest 报错文案）——从内容派生天然满足这一点：同一次写入
// 原样重试会算出同一个 key，一旦内容真的变了（比如 finalContent 不同）key
// 也自动跟着变，不需要调用方自己维护一个计数器或 UUID。
func (c *Client) RecordSessionEvent(ctx context.Context, sessionID string, payload map[string]any) error {
	if c == nil {
		return fmt.Errorf("agentmate: client not configured")
	}

	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("agentmate: encode event payload for idempotency key: %w", err)
	}
	sum := sha256.Sum256(append([]byte(sessionID+"|"), payloadJSON...))
	idempotencyKey := hex.EncodeToString(sum[:])

	req := recordEventRequest{
		ScopeType:      "session",
		ScopeKey:       sessionID,
		SessionID:      sessionID,
		EventType:      "outcome",
		Payload:        payload,
		SourceType:     "anymate",
		SourceID:       sessionID,
		IdempotencyKey: idempotencyKey,
	}
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("agentmate: encode event request: %w", err)
	}

	return c.doJSON(ctx, http.MethodPost, "/api/memory/events", body, nil)
}

// doJSON 发一次带 x-api-key 鉴权的 JSON 请求。out 为 nil 时不解析响应体
// （调用方不关心具体返回内容，比如 RecordSessionEvent），仍然会检查状态码。
func (c *Client) doJSON(ctx context.Context, method, path string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("agentmate: build request %s %s: %w", method, path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", c.apiKey)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("agentmate: request %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("agentmate: read response body for %s %s: %w", method, path, err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("agentmate: %s %s returned %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	if out == nil || len(respBody) == 0 {
		return nil
	}
	if err := json.Unmarshal(respBody, out); err != nil {
		return fmt.Errorf("agentmate: decode response body for %s %s: %w", method, path, err)
	}
	return nil
}
