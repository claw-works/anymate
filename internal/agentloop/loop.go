// Package agentloop 实现 agent 的多轮状态机：接收用户输入 -> 调用
// engine.Engine.SendMessage -> 消费事件流 -> 分流执行工具调用 -> 判断是否
// 继续下一轮 -> 直到无新 tool_call / 达到 maxTurns / ctx 被取消为止。
//
// Loop 只依赖 internal/engine.Engine 接口和本包定义的 ToolExecutor 接口，
// 不感知 HTTP/WS 细节（那是 internal/gateway 的职责），也不感知 pi 或其他
// 具体引擎实现。
package agentloop

import (
	"context"
	"errors"
	"fmt"

	"github.com/claw-works/anymate/internal/engine"
)

// ErrMaxTurnsExceeded 在循环达到 maxTurns 仍未收到"无新 tool_call"的
// 终止信号时返回。调用方在 handler 里已经收到了强制终止前产出的全部事件
// （text_delta / tool_call_end 等），不会因为强制终止而丢失用户已经看到的
// 内容——只是不会再有一个正常的 EventTurnEnd。
var ErrMaxTurnsExceeded = errors.New("agentloop: max turns exceeded")

// DefaultMaxTurns 是 maxTurns 未显式配置（<= 0）时使用的默认值。
const DefaultMaxTurns = 20

// EventType 枚举 Loop 向上（gateway 层）抛出的事件类型。
type EventType string

const (
	EventTextDelta     EventType = "text_delta"      // 增量文本片段，累加得到完整回复
	EventToolCallDelta EventType = "tool_call_delta" // 工具调用参数的增量片段（可选，用于流式展示）
	EventToolCallStart EventType = "tool_call_start" // loop 即将执行某个工具调用
	EventToolCallEnd   EventType = "tool_call_end"   // 某个工具调用已经拿到结果（无论成功还是失败）
	EventTurnEnd       EventType = "turn_end"        // 循环正常结束（无新 tool_call），FinalContent 是最终 assistant 文本
	EventError         EventType = "error"           // engine 错误 / 工具执行错误，均不 panic
)

// Event 是 Run 通过 EventHandler 回调向上抛出的单个事件。
type Event struct {
	Type EventType

	// EventTextDelta
	TextDelta string

	// EventToolCallDelta / EventToolCallStart / EventToolCallEnd
	ToolCallID   string
	ToolCallName string
	ToolCallArgs string // JSON 字符串；delta/start 时是参数片段或完整参数
	ToolResult   string // EventToolCallEnd 时的执行结果（成功结果或错误描述）
	ToolIsError  bool   // EventToolCallEnd 时该次工具调用是否以错误结束

	// EventTurnEnd
	FinalContent string

	// EventError
	Err error
}

// EventHandler 同步消费 Run 产出的每一个事件。返回非 nil error 会立即终止
// Run（视为调用方主动放弃，不再发起后续 SendMessage/工具执行），错误会被
// 包裹后作为 Run 的返回值。handler 不应该阻塞太久——它在 loop 的执行路径上
// 同步调用，慢会直接拖慢 loop 本身的推进节奏。
type EventHandler func(Event) error

// ToolExecutor 执行一次工具调用并返回结果。Loop 本身不区分 server-side /
// client-side——是否需要转发给远端 client 执行、如何等待结果，都是
// ToolExecutor 实现的内部细节（比如通过 internal/gateway 提供的 WS 回调），
// loop 只关心"给一个 ToolCall，最终拿到一个结果或错误"。
//
// 实现约定：
//   - 必须在 ctx 取消后尽快返回 ctx.Err()，不阻塞 Loop 退出。
//   - 不能 panic，任何内部错误都通过返回值的 error 表达。
//   - isError=true 时 result 仍应携带对模型有用的错误描述（会作为
//     role=tool 的消息内容喂给下一轮 SendMessage，让模型有机会感知并处理）；
//     err 非 nil 表示执行本身失败到无法产出这类描述的程度（比如 ctx 取消、
//     内部 panic 恢复等），会终止 Run。
type ToolExecutor interface {
	Execute(ctx context.Context, call engine.ToolCall) (result string, isError bool, err error)
}

// Session 是 Loop 运行所需的可变状态：对话历史 + 工具声明 + 目标模型。
// Loop 通过它读取/追加历史，不直接持有 slice，方便替换成带持久化的实现
// （当前 internal/session 包为空，调用方可以先用一个够用的内存实现，
// 比如 loop_test.go 里的 memSession）。
type Session interface {
	History() []engine.Message
	Append(msg engine.Message)
	Tools() []engine.ToolDef
	Model() string
}

// Loop 是 agent 多轮状态机的执行体。零值不可用，必须通过 New 构造。
type Loop struct {
	engine   engine.Engine
	tools    ToolExecutor
	maxTurns int
}

// New 构造一个 Loop。eng 不能为 nil。tools 为 nil 时用一个"任何工具调用都
// 报错"的空实现兜底，避免 nil 解引用 panic——适用于确定不会有 tool_call 的
// 纯文本对话场景；如果 engine 实际产出了 tool_call_end（比如 pi 自己执行了
// 内置工具后透传），必须传入真正的 ToolExecutor。
//
// maxTurns <= 0 时使用 DefaultMaxTurns。
func New(eng engine.Engine, tools ToolExecutor, maxTurns int) *Loop {
	if tools == nil {
		tools = noopToolExecutor{}
	}
	if maxTurns <= 0 {
		maxTurns = DefaultMaxTurns
	}
	return &Loop{
		engine:   eng,
		tools:    tools,
		maxTurns: maxTurns,
	}
}

// Run 执行完整的多轮状态机，直到满足终止条件之一：
//  1. 一轮 turn_end 后没有新的 tool_call -> 正常结束，向 handler 抛出
//     EventTurnEnd（FinalContent 为最终 assistant 文本），返回 nil。
//  2. 循环轮数超过 maxTurns -> 强制终止，向 handler 抛出 EventError
//     （包裹 ErrMaxTurnsExceeded），Run 返回同一个错误。强制终止前产出的
//     事件都已经交给 handler，不会被吞掉。
//  3. ctx 被取消 -> 终止，Run 返回 ctx.Err()（context.Canceled 或
//     context.DeadlineExceeded），不额外抛 EventError（取消不是异常）。
//
// engine 错误（SendMessage 返回 err，或事件流里出现 engine.EventError）以及
// 循环轮数超限，都只通过 Run 的返回值把错误带出去，不会向 handler 重复抛出
// 一个 Event{Type: EventError}——handler 已经通过之前的事件（text_delta 等）
// 看到了强制终止前产出的部分内容，调用方从返回值就能判断"循环是怎么结束
// 的"。唯一例外是工具执行失败：会先向 handler 抛一个
// Event{Type: EventToolCallEnd, ToolIsError: true}（因为这是一个具体工具调用
// 的结果，UI 需要知道具体哪个调用失败了），再通过返回值终止。整条路径不
// panic。
func (l *Loop) Run(ctx context.Context, session Session, handler EventHandler) error {
	turns := 0
	for {
		turns++
		if turns > l.maxTurns {
			return fmt.Errorf("%w (max=%d)", ErrMaxTurnsExceeded, l.maxTurns)
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		reqEvents, err := l.engine.SendMessage(ctx, engine.EngineRequest{
			Messages: session.History(),
			Tools:    session.Tools(),
			Model:    session.Model(),
		})
		if err != nil {
			return fmt.Errorf("agentloop: engine.SendMessage: %w", err)
		}

		assistantText, pendingToolCalls, engErr, cancelled, herr := l.consumeEngineEvents(ctx, handler, reqEvents)
		if herr != nil {
			return herr
		}
		if cancelled {
			return ctx.Err()
		}
		if engErr != nil {
			return fmt.Errorf("agentloop: engine error event: %w", engErr)
		}

		session.Append(engine.Message{
			Role:      engine.RoleAssistant,
			Content:   assistantText,
			ToolCalls: pendingToolCalls,
		})

		if len(pendingToolCalls) == 0 {
			return handler(Event{Type: EventTurnEnd, FinalContent: assistantText})
		}

		if err := l.dispatchToolCalls(ctx, session, handler, pendingToolCalls); err != nil {
			return err
		}
	}
}

// consumeEngineEvents 消费单轮 SendMessage 返回的事件 channel，把
// text_delta/tool_call_delta 转成 Event 同步交给 handler，累积
// tool_call_end 到 pendingToolCalls，直到 channel 关闭（engine 按契约在
// turn_end 或 error 后关闭）或 ctx 取消。
//
// herr 非 nil 表示 handler 自己返回了错误（调用方主动中止），这种情况下
// Run 直接把 herr 原样返回，不再包裹。
func (l *Loop) consumeEngineEvents(
	ctx context.Context,
	handler EventHandler,
	in <-chan engine.EngineEvent,
) (assistantText string, pendingToolCalls []engine.ToolCall, engErr error, cancelled bool, herr error) {
	for {
		select {
		case <-ctx.Done():
			return assistantText, pendingToolCalls, nil, true, nil
		case ev, ok := <-in:
			if !ok {
				return assistantText, pendingToolCalls, engErr, false, nil
			}
			switch ev.Type {
			case engine.EventTextDelta:
				assistantText += ev.TextDelta
				if err := handler(Event{Type: EventTextDelta, TextDelta: ev.TextDelta}); err != nil {
					return assistantText, pendingToolCalls, engErr, false, err
				}
			case engine.EventToolCallDelta:
				if err := handler(Event{
					Type:         EventToolCallDelta,
					ToolCallID:   ev.ToolCallID,
					ToolCallArgs: ev.ToolCallDelta,
				}); err != nil {
					return assistantText, pendingToolCalls, engErr, false, err
				}
			case engine.EventToolCallEnd:
				pendingToolCalls = append(pendingToolCalls, ev.ToolCall)
			case engine.EventError:
				engErr = ev.Err
			case engine.EventTurnEnd:
				// engine 契约：turn_end 之后应当关闭 channel，这里不主动
				// return，继续走到 !ok 分支，避免依赖 turn_end 和 close
				// 的相对顺序假设。
			}
		}
	}
}

// dispatchToolCalls 顺序执行 pendingToolCalls，把结果追加进 session 历史
// （role=tool），并向 handler 抛出 start/end 进度事件。工具执行返回的
// err（区别于 isError 结果）或 ctx 取消都会立即终止，不再执行剩余工具调用。
func (l *Loop) dispatchToolCalls(
	ctx context.Context,
	session Session,
	handler EventHandler,
	calls []engine.ToolCall,
) error {
	for _, tc := range calls {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := handler(Event{
			Type:         EventToolCallStart,
			ToolCallID:   tc.ID,
			ToolCallName: tc.Name,
			ToolCallArgs: tc.Arguments,
		}); err != nil {
			return err
		}

		result, isError, execErr := l.tools.Execute(ctx, tc)
		if execErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			wrapped := fmt.Errorf("agentloop: tool %q (id=%s): %w", tc.Name, tc.ID, execErr)
			_ = handler(Event{
				Type:         EventToolCallEnd,
				ToolCallID:   tc.ID,
				ToolCallName: tc.Name,
				ToolResult:   execErr.Error(),
				ToolIsError:  true,
			})
			// 工具执行失败（execErr != nil）不 panic，也不静默吞掉：作为
			// role=tool 的错误结果喂回历史，让模型有机会在后续感知，同时
			// 仍把错误上抛终止本次 Run（通过返回值，不重复 emit EventError）。
			session.Append(engine.Message{
				Role:       engine.RoleTool,
				Content:    fmt.Sprintf("error: %v", execErr),
				ToolCallID: tc.ID,
				Name:       tc.Name,
			})
			return wrapped
		}

		if err := handler(Event{
			Type:         EventToolCallEnd,
			ToolCallID:   tc.ID,
			ToolCallName: tc.Name,
			ToolResult:   result,
			ToolIsError:  isError,
		}); err != nil {
			return err
		}
		session.Append(engine.Message{
			Role:       engine.RoleTool,
			Content:    result,
			ToolCallID: tc.ID,
			Name:       tc.Name,
		})
	}
	return nil
}

// noopToolExecutor 是 New(eng, nil, ...) 时的兜底实现：任何工具调用都直接
// 报错。用于"确定不会有 tool_call"的纯文本对话场景；如果 engine 实际产出了
// tool_call_end（比如 pi 自己执行了内置工具后透传），必须传入真正的
// ToolExecutor，不能依赖这个 noop 兜底。
type noopToolExecutor struct{}

func (noopToolExecutor) Execute(ctx context.Context, call engine.ToolCall) (string, bool, error) {
	return "", false, fmt.Errorf("agentloop: no ToolExecutor configured, cannot execute tool %q", call.Name)
}
