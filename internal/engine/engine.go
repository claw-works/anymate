// Package engine 定义可插拔的执行引擎接口。
//
// Engine 是 anymate agent loop 背后真正做推理/决策的东西。第一个实现是
// internal/engine/pi（驱动 pi CLI 子进程），未来可以换成 Claude Code 等其他
// adapter。core/gateway 只依赖这个接口，不感知任何具体引擎的协议细节。
package engine

import "context"

// Role 是消息发送者角色，对齐 OpenAI chat message 的 role 取值。
type Role string

const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// ToolCall 是一次工具调用请求（出现在 assistant 消息里）。
type ToolCall struct {
	ID        string
	Name      string
	Arguments string // JSON 字符串，原样透传，不在这一层解析
}

// Message 是一条对话消息，够表达 OpenAI chat message 的核心字段即可。
type Message struct {
	Role       Role
	Content    string
	ToolCalls  []ToolCall // role=assistant 时，模型请求的工具调用
	ToolCallID string     // role=tool 时，对应的 ToolCall.ID
	Name       string     // role=tool 时，被调用的工具名（部分引擎需要）
}

// ToolDef 是一个可供模型调用的工具定义，对齐 OpenAI function-calling 的
// function 字段（name/description/parameters JSON Schema）。
type ToolDef struct {
	Name        string
	Description string
	Parameters  map[string]any // JSON Schema，原样透传给引擎
}

// EngineRequest 是发给引擎的一次请求：完整对话历史 + 可用工具 + 目标模型。
type EngineRequest struct {
	Messages []Message
	Tools    []ToolDef
	Model    string
}

// EventType 枚举引擎产出的事件类型。引擎内部协议细节（pi 的 JSON 字段名等）
// 不能泄漏到这里，adapter 负责翻译成这套统一事件。
type EventType string

const (
	EventTextDelta     EventType = "text_delta"      // 增量文本片段，累加得到完整回复
	EventToolCallDelta EventType = "tool_call_delta" // 工具调用参数的增量片段（可选，用于流式展示）
	EventToolCallEnd   EventType = "tool_call_end"   // 一次工具调用完整完成，带完整 ToolCall
	EventTurnEnd       EventType = "turn_end"        // 一轮对话结束（引擎认为该发的都发完了）
	EventError         EventType = "error"           // 引擎侧错误，Err 字段带详情
)

// EngineEvent 是引擎产出的单个事件，通过 channel 流式吐给调用方。
type EngineEvent struct {
	Type EventType

	// EventTextDelta
	TextDelta string

	// EventToolCallDelta / EventToolCallEnd
	ToolCallID    string
	ToolCallDelta string   // EventToolCallDelta: 本次新增的参数 JSON 片段
	ToolCall      ToolCall // EventToolCallEnd: 完整的工具调用

	// EventError
	Err error
}

// Engine 是执行引擎的统一接口。SendMessage 发出一次请求，返回一个只读事件
// channel；引擎完成（EventTurnEnd 或 EventError）后必须关闭 channel。
//
// 取消：调用方通过 ctx 取消即可，引擎必须在 ctx.Done() 后尽快停止产出事件并
// 关闭 channel，不需要额外的 Cancel 方法。
type Engine interface {
	SendMessage(ctx context.Context, req EngineRequest) (<-chan EngineEvent, error)
}
