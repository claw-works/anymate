// protocol.go 实现 WS 帧编解码（对齐 notes/01-design.md §3 的协议）以及把
// internal/agentloop.Loop 的事件流编码成 server→client 帧的适配层。
//
// 帧方向：
//   - client → server: user_message / tool_result / register_tools / cancel
//   - server → client: text_delta / tool_call / tool_call_start /
//     tool_call_end / turn_end / error / cancelled
//
// 命名对齐 openai_types.go 已有的 OpenAI 风格（tool_calls 下的
// function.name/arguments），不重新发明命名规范；这套帧类型服务于
// /api/sessions/{id}/stream，与 /api/openai/chat/completions 用的
// ChatCompletion* 类型互不复用（两套 gateway 概念并存，见 server.go 包级文档）。
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"nhooyr.io/websocket"

	"github.com/claw-works/anymate/internal/agentloop"
	"github.com/claw-works/anymate/internal/agentmate"
	"github.com/claw-works/anymate/internal/engine"
)

// ---- client -> server ----

// clientFrameType 只用于探测帧类型，具体字段解析走对应的 xxxFrame 结构体。
type clientFrameType struct {
	Type string `json:"type"`
}

const (
	frameUserMessage   = "user_message"
	frameToolResult    = "tool_result"
	frameRegisterTools = "register_tools"
	frameCancel        = "cancel"
)

// userMessageFrame 对应 §3.1 user_message：用户发送一条消息，触发一次
// loop.Run。
type userMessageFrame struct {
	Type    string `json:"type"`
	Content string `json:"content"`
}

// toolResultFrame 对应 §3.1 tool_result：client 执行完 server 派发下来的
// client-side 工具调用后回传结果。
type toolResultFrame struct {
	Type       string `json:"type"`
	ToolCallID string `json:"tool_call_id"`
	Content    string `json:"content"`
	IsError    bool   `json:"is_error"`
}

// registerToolsFrame 对应 §3.1 register_tools：client 一次性上报自己能
// 执行哪些 client-side 工具。
type registerToolsFrame struct {
	Type  string              `json:"type"`
	Tools []registeredToolDef `json:"tools"`
}

type registeredToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

// cancelFrame 对应 §3.1 cancel：用户主动取消当前进行中的 loop。
type cancelFrame struct {
	Type string `json:"type"`
}

// ClientFrame 是解码 client 帧后的统一结果，Gateway 按 Kind 分流处理，
// 无需在调用处重复做类型探测。
type ClientFrame struct {
	Kind        string
	UserMessage string              // Kind == frameUserMessage
	ToolResult  toolResultFrame     // Kind == frameToolResult
	Tools       []registeredToolDef // Kind == frameRegisterTools
}

// decodeClientFrame 解析浏览器端发来的一条 WS 文本帧。未知 type 或非法 JSON
// 都返回 error，调用方应该以 error 帧回应而不是让连接直接挂掉。
func decodeClientFrame(data []byte) (ClientFrame, error) {
	var probe clientFrameType
	if err := json.Unmarshal(data, &probe); err != nil {
		return ClientFrame{}, fmt.Errorf("gateway: invalid frame JSON: %w", err)
	}

	switch probe.Type {
	case frameUserMessage:
		var f userMessageFrame
		if err := json.Unmarshal(data, &f); err != nil {
			return ClientFrame{}, fmt.Errorf("gateway: invalid user_message frame: %w", err)
		}
		return ClientFrame{Kind: frameUserMessage, UserMessage: f.Content}, nil

	case frameToolResult:
		var f toolResultFrame
		if err := json.Unmarshal(data, &f); err != nil {
			return ClientFrame{}, fmt.Errorf("gateway: invalid tool_result frame: %w", err)
		}
		if f.ToolCallID == "" {
			return ClientFrame{}, fmt.Errorf("gateway: tool_result frame missing tool_call_id")
		}
		return ClientFrame{Kind: frameToolResult, ToolResult: f}, nil

	case frameRegisterTools:
		var f registerToolsFrame
		if err := json.Unmarshal(data, &f); err != nil {
			return ClientFrame{}, fmt.Errorf("gateway: invalid register_tools frame: %w", err)
		}
		return ClientFrame{Kind: frameRegisterTools, Tools: f.Tools}, nil

	case frameCancel:
		return ClientFrame{Kind: frameCancel}, nil

	case "":
		return ClientFrame{}, fmt.Errorf("gateway: frame missing \"type\" field")

	default:
		return ClientFrame{}, fmt.Errorf("gateway: unknown frame type %q", probe.Type)
	}
}

// ---- server -> client ----

// serverFrame 是所有 server→client 帧的公共编码入口。字段用 omitempty
// 避免每种帧类型都单独定义一个结构体——§3.2 的帧字段并集不大，一个结构体
// 承载所有可能字段，marshal 时按 Type 只填充相关字段更省代码，且不会跟
// ChatCompletionChunk 等既有类型产生歧义（不同的 json tag 集合）。
type serverFrame struct {
	Type string `json:"type"`

	// text_delta
	Delta string `json:"delta,omitempty"`

	// tool_call / tool_call_start / tool_call_end
	ToolCallID string                 `json:"tool_call_id,omitempty"`
	Name       string                 `json:"name,omitempty"`     // tool_call_start/end 用的工具名
	Function   *toolCallFunctionFrame `json:"function,omitempty"` // tool_call 用
	Result     string                 `json:"result,omitempty"`   // tool_call_end 用
	IsError    bool                   `json:"is_error,omitempty"`

	// turn_end
	FinalContent string `json:"final_content,omitempty"`

	// error
	Message string `json:"message,omitempty"`
	Code    string `json:"code,omitempty"`
}

type toolCallFunctionFrame struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// error 帧的 code 取值（§3.2 error 帧文档里列出的三种）。
const (
	errCodeEngine   = "engine_error"
	errCodeMaxTurns = "max_turns_exceeded"
	errCodeInternal = "internal"
)

func encodeFrame(f serverFrame) ([]byte, error) {
	b, err := json.Marshal(f)
	if err != nil {
		return nil, fmt.Errorf("gateway: encode server frame type=%s: %w", f.Type, err)
	}
	return b, nil
}

func textDeltaFrame(delta string) serverFrame {
	return serverFrame{Type: "text_delta", Delta: delta}
}

func toolCallFrame(toolCallID, name, arguments string) serverFrame {
	return serverFrame{
		Type:       "tool_call",
		ToolCallID: toolCallID,
		Function:   &toolCallFunctionFrame{Name: name, Arguments: arguments},
	}
}

func toolCallStartFrame(toolCallID, name string) serverFrame {
	return serverFrame{Type: "tool_call_start", ToolCallID: toolCallID, Name: name}
}

func toolCallEndFrame(toolCallID, name, result string, isError bool) serverFrame {
	return serverFrame{
		Type:       "tool_call_end",
		ToolCallID: toolCallID,
		Name:       name,
		Result:     result,
		IsError:    isError,
	}
}

func turnEndFrame(finalContent string) serverFrame {
	return serverFrame{Type: "turn_end", FinalContent: finalContent}
}

func errorFrame(code, message string) serverFrame {
	return serverFrame{Type: "error", Code: code, Message: message}
}

// safeConn 包一层写锁：user_message 触发的 loop.Run 在独立 goroutine 里跑
// （见 server.go serveSession 的并发说明），期间它编码写帧的路径
// （wsLoopRunner.writeFrame / Gateway.forwardEngineEvent）与主循环自己写的
// error/cancelled 帧（decodeClientFrame 失败、cancel 帧响应）会并发触达同一
// 个 *websocket.Conn。nhooyr.io/websocket 的 Conn.Write 不允许并发调用，
// 所有写路径必须经过这把锁，读路径（serveSession 主循环的 conn.Read）不受
// 影响——WS 协议本身只允许单一读者，但读写可以并发。
type safeConn struct {
	mu   sync.Mutex
	conn *websocket.Conn
}

func newSafeConn(conn *websocket.Conn) *safeConn {
	return &safeConn{conn: conn}
}

func (c *safeConn) writeFrame(ctx context.Context, f serverFrame) error {
	b, err := encodeFrame(f)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn.Write(ctx, websocket.MessageText, b)
}

func cancelledFrame() serverFrame {
	return serverFrame{Type: "cancelled"}
}

// ---- agentloop.Loop <-> WS 帧 适配层 ----
//
// server.go 定义的 LoopRunner 接口是 Run(ctx, userInput string, onEvent
// func(engine.EngineEvent)) error——onEvent 用的是 engine 层事件类型，装不下
// agentloop.Event 独有的 tool_call_start/turn_end 区分（engine.EngineEvent
// 没有 start，只有 end；也没有 turn_end 携带的 FinalContent 语义）。按
// 设计文档 §3.2，tool_call_start/turn_end 都是要下发给 client 的独立帧，
// 不能在适配时丢掉。
//
// 因此 loopSession（下面）不通过 onEvent 回调转发事件，而是在
// EventHandler 里直接把每个 agentloop.Event 编码成对应帧、写去 WS 连接——
// LoopRunner 接口本身只约束"能不能被 Gateway 调用"，不约束"实现内部怎么
// 上报事件"。onEvent 参数仍然接收（满足接口签名），但本实现故意留空不调，
// 见 Run 方法内注释。

// memAgentSession 是 agentloop.Session 的最小内存实现，一个 WS session
// 绑定一个实例，贯穿该 session 的整个生命周期（多次 user_message 复用同一份
// 历史，符合"多轮对话"语义，而不是每条消息都从空历史开始）。
type memAgentSession struct {
	mu      sync.Mutex
	history []engine.Message
	tools   []engine.ToolDef
	model   string
}

func newMemAgentSession(model string, tools []engine.ToolDef) *memAgentSession {
	return &memAgentSession{model: model, tools: tools}
}

func (s *memAgentSession) History() []engine.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]engine.Message, len(s.history))
	copy(out, s.history)
	return out
}

func (s *memAgentSession) Append(msg engine.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history = append(s.history, msg)
}

func (s *memAgentSession) Tools() []engine.ToolDef {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]engine.ToolDef, len(s.tools))
	copy(out, s.tools)
	return out
}

func (s *memAgentSession) Model() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.model
}

func (s *memAgentSession) setTools(tools []engine.ToolDef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tools = tools
}

// wsLoopRunner 实现 LoopRunner：把 *agentloop.Loop 接到一条具体的 WS 连接
// 上，userInput 追加进 session 历史后驱动 loop.Run，期间产出的每个
// agentloop.Event 编码成 §3.2 帧写回 conn。
//
// 一个 wsLoopRunner 绑定一个 Session（server.go 里的 gateway Session，与本
// 结构体同名的 agentloop.Session 是不同的接口，注意区分），生命周期与该
// session 的历史一致。
type wsLoopRunner struct {
	loop      *agentloop.Loop
	session   *memAgentSession
	sessionID string          // 用于 agentmate context pack / memory event 的 scope_key，不参与 WS 协议
	agentmate *agentmate.Client // nil 表示未配置，PackContext/RecordSessionEvent 相关逻辑全部跳过

	mu           sync.Mutex
	conn         *safeConn // 当前绑定的连接；无连接（尚未 dial 或已断开）时为 nil
	contextPacked bool     // 是否已经为本 session 注入过一次 agentmate context pack
}

func newWSLoopRunner(loop *agentloop.Loop, model string, tools []engine.ToolDef, sessionID string, am *agentmate.Client) *wsLoopRunner {
	return &wsLoopRunner{
		loop:      loop,
		session:   newMemAgentSession(model, tools),
		sessionID: sessionID,
		agentmate: am,
	}
}

// NewWSLoopRunner 是 newWSLoopRunner 的导出版本，供包外调用方（如
// cmd/anymate-gateway/main.go）在组装 LoopFactory 时使用——main.go 无法
// 直接引用包内小写的 wsLoopRunner/memAgentSession 细节，只需要知道
// "给一个 *agentloop.Loop + model + 初始工具集，能拿到一个 LoopRunner"。
// 返回类型是包内的 *wsLoopRunner，但对外只暴露 LoopRunner 接口，实现细节
// （bindConn/setTools 等可选能力）仍然通过 server.go 里的接口断言处理，
// 不需要 main.go 关心。
//
// am 为 nil 表示 agentmate 未配置（比如本地开发没设
// AGENTMATE_URL/AGENTMATE_API_KEY）——context pack 注入和 memory 事件写回
// 都会被跳过，不影响 loop 本身的运行，不当作错误。
func NewWSLoopRunner(loop *agentloop.Loop, model string, tools []engine.ToolDef, sessionID string, am *agentmate.Client) LoopRunner {
	return newWSLoopRunner(loop, model, tools, sessionID, am)
}

// bindConn 把当前连接绑定进来，供 Run 内部写帧；解绑时传 nil。调用方
// （serveSession）负责在连接生命周期的起止调用。
func (r *wsLoopRunner) bindConn(conn *safeConn) {
	r.mu.Lock()
	r.conn = conn
	r.mu.Unlock()
}

func (r *wsLoopRunner) setTools(tools []engine.ToolDef) {
	r.session.setTools(tools)
}

func (r *wsLoopRunner) writeFrame(ctx context.Context, f serverFrame) error {
	r.mu.Lock()
	conn := r.conn
	r.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("gateway: wsLoopRunner has no bound connection")
	}
	return conn.writeFrame(ctx, f)
}

// Run 满足 LoopRunner 接口。onEvent 故意不调用——见本文件顶部适配层注释：
// engine.EngineEvent 表达不了 agentloop.Event 的全部帧语义，本实现直接把
// 事件编码写 WS 连接，onEvent 只是为了满足接口签名而存在的参数。调用方如果
// 传了非 nil onEvent 也不会被静默丢弃预期结果——因为 Gateway 当前的
// serveSession 调用点本身就不传 onEvent 相关逻辑（见 server.go 改动）。
//
// agentmate 集成（context pack 注入 + memory 事件写回）都在这一层做，不
// 下沉进 agentloop.Loop——Loop 的既定原则是"只依赖 engine.Engine 和
// ToolExecutor，不感知外部服务"，agentmate 是 gateway 层的适配细节。
func (r *wsLoopRunner) Run(ctx context.Context, userInput string, onEvent func(engine.EngineEvent)) error {
	_ = onEvent // 接口要求的参数，本实现不使用，见方法文档。

	r.maybeInjectContextPack(ctx, userInput)

	r.session.Append(engine.Message{Role: engine.RoleUser, Content: userInput})

	handler := func(ev agentloop.Event) error {
		var frame serverFrame
		switch ev.Type {
		case agentloop.EventTextDelta:
			frame = textDeltaFrame(ev.TextDelta)
		case agentloop.EventToolCallDelta:
			// §3.2 未定义独立的 tool_call_delta 帧（工具参数流式增量目前
			// 无 client 消费方，pi adapter 现状也是一次性给全量参数，见
			// openai_types.go 里 ChunkToolCallDelta 的同类说明）。不编造
			// 协议之外的帧，直接跳过，不算错误。
			return nil
		case agentloop.EventToolCallStart:
			frame = toolCallStartFrame(ev.ToolCallID, ev.ToolCallName)
		case agentloop.EventToolCallEnd:
			frame = toolCallEndFrame(ev.ToolCallID, ev.ToolCallName, ev.ToolResult, ev.ToolIsError)
		case agentloop.EventTurnEnd:
			frame = turnEndFrame(ev.FinalContent)
			r.recordTurnCompleted(ctx, userInput, ev.FinalContent)
		case agentloop.EventError:
			frame = errorFrame(errCodeEngine, ev.Err.Error())
		default:
			return fmt.Errorf("gateway: unknown agentloop event type %q", ev.Type)
		}
		return r.writeFrame(ctx, frame)
	}

	err := r.loop.Run(ctx, r.session, handler)
	if err == nil {
		return nil
	}

	// loop.Run 出错时（ctx 取消除外）§3.2 要求下发一个 error 帧——loop 本身
	// 只通过返回值带错误，不会重复 emit EventError（见 loop.go Run 方法
	// 文档），这里补齐 gateway 层的帧下发职责。ctx 取消走 cancelled 帧，
	// 由 serveSession 在读到 cancel 帧/连接关闭时统一下发，这里不重复处理，
	// 避免同一次取消下发两条帧。
	if ctx.Err() != nil {
		return err
	}

	code := errCodeInternal
	if errors.Is(err, agentloop.ErrMaxTurnsExceeded) {
		code = errCodeMaxTurns
	}
	_ = r.writeFrame(ctx, errorFrame(code, err.Error()))
	return err
}

// maybeInjectContextPack 在本 session 的第一条 user_message 之前，向
// agentmate 请求一份聚合上下文（memory/skill/knowledge 三层），作为一条
// RoleSystem 消息插到历史最前面。只做一次——多轮对话复用同一份注入，不在
// 每条消息上都重新 pack（那样既浪费也会让"上下文"随对话推进漂移，模型看到
// 的注入信息应该是这个 session 开始时的一次性快照）。
//
// agentmate 未配置或请求失败：跳过，不阻塞、不报错——对话继续正常进行，
// 只是少一份背景记忆，这符合"部分能力好于完全不可用"的降级原则，符合
// README 里"agentmate 是共享服务，不做特殊耦合"的既定设计。失败原因写日志
// 供排查，不下发给 client（client 不该因为一个可选增强功能失败而看到错误
// 帧）。
func (r *wsLoopRunner) maybeInjectContextPack(ctx context.Context, firstUserInput string) {
	if r.agentmate == nil {
		return
	}

	r.mu.Lock()
	already := r.contextPacked
	r.contextPacked = true
	r.mu.Unlock()
	if already {
		return
	}

	rendered, err := r.agentmate.PackContext(ctx, firstUserInput, r.sessionID)
	if err != nil {
		log.Printf("gateway: agentmate context pack failed for session %s: %v", r.sessionID, err)
		return
	}
	if rendered == "" {
		return
	}
	r.session.Append(engine.Message{Role: engine.RoleSystem, Content: rendered})
}

// recordTurnCompleted 在一轮对话正常结束（EventTurnEnd）后，异步向
// agentmate 记一条 memory 事件。异步是因为这不是对话本身的一部分——client
// 已经拿到 turn_end 帧，不应该被一个可选的记忆写回拖慢；ctx 取消/连接关闭
// 后事件写入也理应继续尝试（用 context.Background() 派生超时，不复用会话
// ctx），避免"用户刚看到回复就关掉页面"导致这一轮的记忆静默丢失。
//
// 只落 event 不落 entry，理由见 agentmate.Client.RecordSessionEvent 文档。
func (r *wsLoopRunner) recordTurnCompleted(_ context.Context, userInput, finalContent string) {
	if r.agentmate == nil {
		return
	}
	sessionID := r.sessionID
	am := r.agentmate
	go func() {
		writeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		payload := map[string]any{
			"user_input":    userInput,
			"final_content": finalContent,
		}
		if err := am.RecordSessionEvent(writeCtx, sessionID, payload); err != nil {
			log.Printf("gateway: agentmate record session event failed for session %s: %v", sessionID, err)
		}
	}()
}
