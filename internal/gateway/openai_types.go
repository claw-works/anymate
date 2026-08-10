// Package gateway 是 OpenAI Chat Completions 协议兼容层：把
// POST /api/openai/chat/completions 的请求体解析、转发给 engine.Engine，再把
// engine.EngineEvent 编码回 OpenAI 的非流式/SSE 流式响应格式。
package gateway

// ChatCompletionRequest 对齐 OpenAI /v1/chat/completions 请求体，只取本项目
// 用得到的字段。
type ChatCompletionRequest struct {
	Model    string        `json:"model"`
	Messages []ChatMessage `json:"messages"`
	Tools    []Tool        `json:"tools,omitempty"`
	Stream   bool          `json:"stream,omitempty"`
}

// ChatMessage 对齐 OpenAI chat message。
type ChatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	Name       string     `json:"name,omitempty"`
}

// Tool 对齐 OpenAI function-calling 的 tools[] 元素。
type Tool struct {
	Type     string       `json:"type"` // 目前只有 "function"
	Function ToolFunction `json:"function"`
}

type ToolFunction struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

// ToolCall 对齐 OpenAI 响应里 message.tool_calls[] 元素。
type ToolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"` // "function"
	Function ToolCallFunction `json:"function"`
}

type ToolCallFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"` // JSON 字符串
}

// ChatCompletionResponse 是非流式响应体。
type ChatCompletionResponse struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []Choice `json:"choices"`
	Usage   Usage    `json:"usage"`
}

type Choice struct {
	Index        int         `json:"index"`
	Message      ChatMessage `json:"message"`
	FinishReason string      `json:"finish_reason"`
}

type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ChatCompletionChunk 是流式响应每个 SSE data 事件的载荷。
type ChatCompletionChunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []ChunkChoice `json:"choices"`
}

type ChunkChoice struct {
	Index        int        `json:"index"`
	Delta        ChunkDelta `json:"delta"`
	FinishReason *string    `json:"finish_reason"`
}

// ChunkDelta 是流式增量，字段按 OpenAI 语义均为可选（omitempty）。
type ChunkDelta struct {
	Role      string               `json:"role,omitempty"`
	Content   string               `json:"content,omitempty"`
	ToolCalls []ChunkToolCallDelta `json:"tool_calls,omitempty"`
}

// ChunkToolCallDelta 是流式 tool_calls 增量元素；OpenAI 协议里第一个包含
// index/id/type/function.name，后续包只带 index + function.arguments 增量。
// 这版 pi 的 toolcall_end 是一次性给全量结果，我们没有真正的“逐步流式工具
// 参数”，所以流式响应里的 tool_calls 增量退化成“一个包给全量”，不违反协议
// 格式，只是没有分片的实际效果。
type ChunkToolCallDelta struct {
	Index    int                    `json:"index"`
	ID       string                 `json:"id,omitempty"`
	Type     string                 `json:"type,omitempty"`
	Function *ToolCallFunctionDelta `json:"function,omitempty"`
}

type ToolCallFunctionDelta struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}
