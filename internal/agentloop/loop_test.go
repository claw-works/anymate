package agentloop

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/claw-works/anymate/internal/engine"
)

// ---- test doubles ----

// mockEngine 按顺序回放预先配置好的 SendMessage 调用结果，每次调用消费一个
// []engine.EngineEvent 脚本，编码成一个 channel 返回。用于精确控制 Run 每一轮
// 看到的事件序列，不依赖真实 pi/网络。
type mockEngine struct {
	mu    sync.Mutex
	calls int

	// scripts[i] 是第 i 次 SendMessage 调用要回放的事件序列（i 从 0 开始）。
	// 如果 calls 超过 len(scripts)，用 fallback（默认返回一个空 turn_end）。
	scripts [][]engine.EngineEvent

	// sendErr[i] 非 nil 时，第 i 次调用直接返回该 error（不产出事件）。
	sendErr map[int]error

	// 每次调用后记录收到的请求，供测试断言历史是否正确传递。
	gotRequests []engine.EngineRequest
}

func (m *mockEngine) SendMessage(ctx context.Context, req engine.EngineRequest) (<-chan engine.EngineEvent, error) {
	m.mu.Lock()
	idx := m.calls
	m.calls++
	m.gotRequests = append(m.gotRequests, req)
	m.mu.Unlock()

	if err, ok := m.sendErr[idx]; ok && err != nil {
		return nil, err
	}

	var script []engine.EngineEvent
	if idx < len(m.scripts) {
		script = m.scripts[idx]
	} else {
		script = []engine.EngineEvent{{Type: engine.EventTurnEnd}}
	}

	ch := make(chan engine.EngineEvent, len(script))
	for _, ev := range script {
		ch <- ev
	}
	close(ch)
	return ch, nil
}

func (m *mockEngine) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// mockExecutor 是一个可配置的 ToolExecutor：默认返回固定结果，也可以注入
// error 来验证"Engine/Executor 报错时 loop 捕获错误并终止而不 panic"这一路径
// 的对称场景（这里主要用于工具执行失败，Engine 报错单独用 mockEngine.sendErr /
// EventError 覆盖）。
type mockExecutor struct {
	mu      sync.Mutex
	calls   []engine.ToolCall
	result  string
	isError bool
	err     error
}

func (m *mockExecutor) Execute(ctx context.Context, call engine.ToolCall) (string, bool, error) {
	m.mu.Lock()
	m.calls = append(m.calls, call)
	m.mu.Unlock()
	if m.err != nil {
		return "", false, m.err
	}
	res := m.result
	if res == "" {
		res = "ok:" + call.Name
	}
	return res, m.isError, nil
}

// memSession 是 Session 接口的最小内存实现，够 Loop 测试用。
type memSession struct {
	mu       sync.Mutex
	history  []engine.Message
	tools    []engine.ToolDef
	modelStr string
}

func newMemSession() *memSession { return &memSession{} }

func (s *memSession) History() []engine.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]engine.Message, len(s.history))
	copy(out, s.history)
	return out
}

func (s *memSession) Append(msg engine.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history = append(s.history, msg)
}

func (s *memSession) Tools() []engine.ToolDef { return s.tools }
func (s *memSession) Model() string           { return s.modelStr }

// collectHandler 把 Run 抛出的事件全部收集到切片里，供断言。
func collectHandler() (EventHandler, func() []Event) {
	var mu sync.Mutex
	var events []Event
	h := func(ev Event) error {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, ev)
		return nil
	}
	get := func() []Event {
		mu.Lock()
		defer mu.Unlock()
		out := make([]Event, len(events))
		copy(out, events)
		return out
	}
	return h, get
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// ---- (1) 单轮无工具调用正常返回终止 ----

func TestRun_SingleTurn_NoToolCalls_TerminatesNormally(t *testing.T) {
	eng := &mockEngine{
		scripts: [][]engine.EngineEvent{
			{
				{Type: engine.EventTextDelta, TextDelta: "hello "},
				{Type: engine.EventTextDelta, TextDelta: "world"},
				{Type: engine.EventTurnEnd},
			},
		},
	}
	exec := &mockExecutor{}
	loop := New(eng, exec, DefaultMaxTurns)
	session := newMemSession()
	handler, getEvents := collectHandler()

	err := loop.Run(testCtx(t), session, handler)
	if err != nil {
		t.Fatalf("Run returned unexpected error: %v", err)
	}
	if got := eng.callCount(); got != 1 {
		t.Fatalf("expected exactly 1 SendMessage call, got %d", got)
	}
	if len(exec.calls) != 0 {
		t.Fatalf("expected no tool executions, got %d", len(exec.calls))
	}

	events := getEvents()
	if len(events) != 3 {
		t.Fatalf("expected 3 events (2 text_delta + 1 turn_end), got %d: %+v", len(events), events)
	}
	last := events[len(events)-1]
	if last.Type != EventTurnEnd || last.FinalContent != "hello world" {
		t.Fatalf("expected final turn_end with content %q, got %+v", "hello world", last)
	}

	hist := session.History()
	if len(hist) != 1 || hist[0].Role != engine.RoleAssistant || hist[0].Content != "hello world" {
		t.Fatalf("expected single assistant message with full text appended, got %+v", hist)
	}
}

// ---- (2) 多轮工具调用循环执行并在无新工具调用时终止 ----

func TestRun_MultiTurn_ToolCalls_LoopsThenTerminates(t *testing.T) {
	eng := &mockEngine{
		scripts: [][]engine.EngineEvent{
			// 第 1 轮：模型请求调用一个工具。
			{
				{Type: engine.EventTextDelta, TextDelta: "let me check"},
				{Type: engine.EventToolCallEnd, ToolCall: engine.ToolCall{ID: "call-1", Name: "search", Arguments: `{"q":"x"}`}},
				{Type: engine.EventTurnEnd},
			},
			// 第 2 轮：拿到工具结果后，模型再请求一次工具调用。
			{
				{Type: engine.EventToolCallEnd, ToolCall: engine.ToolCall{ID: "call-2", Name: "fetch", Arguments: `{}`}},
				{Type: engine.EventTurnEnd},
			},
			// 第 3 轮：不再请求工具，正常结束。
			{
				{Type: engine.EventTextDelta, TextDelta: "final answer"},
				{Type: engine.EventTurnEnd},
			},
		},
	}
	exec := &mockExecutor{}
	loop := New(eng, exec, DefaultMaxTurns)
	session := newMemSession()
	handler, getEvents := collectHandler()

	err := loop.Run(testCtx(t), session, handler)
	if err != nil {
		t.Fatalf("Run returned unexpected error: %v", err)
	}
	if got := eng.callCount(); got != 3 {
		t.Fatalf("expected exactly 3 SendMessage calls, got %d", got)
	}
	if len(exec.calls) != 2 {
		t.Fatalf("expected 2 tool executions, got %d: %+v", len(exec.calls), exec.calls)
	}
	if exec.calls[0].Name != "search" || exec.calls[1].Name != "fetch" {
		t.Fatalf("unexpected tool execution order: %+v", exec.calls)
	}

	events := getEvents()
	last := events[len(events)-1]
	if last.Type != EventTurnEnd || last.FinalContent != "final answer" {
		t.Fatalf("expected final turn_end with content %q, got %+v", "final answer", last)
	}

	// 校验第 2 次 SendMessage 收到的历史里包含第 1 轮 assistant 消息 + 工具结果。
	if len(eng.gotRequests) != 3 {
		t.Fatalf("expected 3 recorded requests, got %d", len(eng.gotRequests))
	}
	secondReqHistory := eng.gotRequests[1].Messages
	if len(secondReqHistory) != 2 {
		t.Fatalf("expected 2 history messages before 2nd call (assistant+tool), got %d: %+v", len(secondReqHistory), secondReqHistory)
	}
	if secondReqHistory[0].Role != engine.RoleAssistant || secondReqHistory[1].Role != engine.RoleTool {
		t.Fatalf("unexpected roles in history before 2nd call: %+v", secondReqHistory)
	}
	if secondReqHistory[1].ToolCallID != "call-1" || secondReqHistory[1].Content != "ok:search" {
		t.Fatalf("unexpected tool result message: %+v", secondReqHistory[1])
	}

	// 最终历史应有 5 条：assistant(轮1) + tool(call-1) + assistant(轮2) + tool(call-2) + assistant(轮3)。
	hist := session.History()
	if len(hist) != 5 {
		t.Fatalf("expected 5 history messages at end, got %d: %+v", len(hist), hist)
	}
}

// ---- (3) 达到 maxTurns 强制终止 ----

func TestRun_MaxTurnsExceeded_ForcesTermination(t *testing.T) {
	// engine 每一轮都请求一次工具调用，永不产出无工具调用的 turn_end，
	// 制造一个"停不下来"的场景，验证 maxTurns 会强制截停。
	eng := &mockEngine{}
	exec := &mockExecutor{}
	const maxTurns = 3
	loop := New(eng, exec, maxTurns)
	session := newMemSession()
	handler, getEvents := collectHandler()

	// mockEngine 默认脚本用不了（每次都要返回 tool_call_end），改写一个
	// 永远请求工具调用的 fallback：用足够多的脚本条目覆盖 maxTurns+1 次调用。
	for i := 0; i < maxTurns+2; i++ {
		eng.scripts = append(eng.scripts, []engine.EngineEvent{
			{Type: engine.EventToolCallEnd, ToolCall: engine.ToolCall{ID: "call", Name: "loopforever"}},
			{Type: engine.EventTurnEnd},
		})
	}

	err := loop.Run(testCtx(t), session, handler)
	if err == nil {
		t.Fatalf("expected ErrMaxTurnsExceeded, got nil")
	}
	if !errors.Is(err, ErrMaxTurnsExceeded) {
		t.Fatalf("expected error wrapping ErrMaxTurnsExceeded, got: %v", err)
	}
	if got := eng.callCount(); got != maxTurns {
		t.Fatalf("expected exactly %d SendMessage calls before forced termination, got %d", maxTurns, got)
	}

	// 强制终止前的部分事件（text/tool_call_end 等）仍应已经抛给 handler，
	// 不能因为最终返回 error 就把已产出的内容吞掉。
	events := getEvents()
	if len(events) == 0 {
		t.Fatalf("expected some events to have been emitted before forced termination, got none")
	}
	for _, ev := range events {
		if ev.Type == EventTurnEnd {
			t.Fatalf("did not expect a normal EventTurnEnd when loop is forced to stop by maxTurns, got: %+v", ev)
		}
	}
}

// ---- (4) Engine 返回错误时循环捕获错误并终止而不 panic ----

func TestRun_EngineSendMessageError_TerminatesWithoutPanic(t *testing.T) {
	wantErr := errors.New("boom: engine unavailable")
	eng := &mockEngine{
		sendErr: map[int]error{0: wantErr},
	}
	exec := &mockExecutor{}
	loop := New(eng, exec, DefaultMaxTurns)
	session := newMemSession()
	handler, _ := collectHandler()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Run panicked: %v", r)
		}
	}()

	err := loop.Run(testCtx(t), session, handler)
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected Run to return the engine error, got: %v", err)
	}
	if got := eng.callCount(); got != 1 {
		t.Fatalf("expected exactly 1 SendMessage call, got %d", got)
	}
}

// (4b) 事件流里出现 EventError（而不是 SendMessage 直接返回 error）时，同样
// 要捕获并终止，不 panic。这是设计文档里"Error 状态"的另一条触发路径。
func TestRun_EngineEventError_TerminatesWithoutPanic(t *testing.T) {
	wantErr := errors.New("boom: model call failed mid-stream")
	eng := &mockEngine{
		scripts: [][]engine.EngineEvent{
			{
				{Type: engine.EventTextDelta, TextDelta: "partial"},
				{Type: engine.EventError, Err: wantErr},
			},
		},
	}
	exec := &mockExecutor{}
	loop := New(eng, exec, DefaultMaxTurns)
	session := newMemSession()
	handler, getEvents := collectHandler()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Run panicked: %v", r)
		}
	}()

	err := loop.Run(testCtx(t), session, handler)
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected Run to return the engine event error, got: %v", err)
	}

	events := getEvents()
	if len(events) != 1 || events[0].Type != EventTextDelta {
		t.Fatalf("expected only the text_delta emitted before the error, got: %+v", events)
	}
}

// ---- 额外：context 取消不应 panic，应干净返回 context.Canceled ----

func TestRun_ContextCancelled_ReturnsCleanly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 提前取消

	eng := &mockEngine{
		scripts: [][]engine.EngineEvent{
			{{Type: engine.EventTurnEnd}},
		},
	}
	exec := &mockExecutor{}
	loop := New(eng, exec, DefaultMaxTurns)
	session := newMemSession()
	handler, _ := collectHandler()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Run panicked: %v", r)
		}
	}()

	err := loop.Run(ctx, session, handler)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}
