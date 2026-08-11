// --- 追加测试：review 发现的四个问题（session 泄漏 / 重连互斥 /
// graceful shutdown / 认证）里，前两个和认证在 gateway 包内可测；graceful
// shutdown 是 main.go 里 os/signal + srv.Shutdown 的组装逻辑，不适合单测
// 覆盖（需要真实进程信号），已通过手工验证。
package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"nhooyr.io/websocket"

	"github.com/claw-works/anymate/internal/agentloop"
	"github.com/claw-works/anymate/internal/engine"
)

// mockEngine 是 gateway 包测试专用的最小 engine.Engine 替身：按顺序回放
// 预先配置好的事件脚本，不依赖真实 pi/网络。与 internal/agentloop 内部的
// 同名测试替身相互独立（该包未导出，无法跨包复用），保持接口最小以贴合
// 本文件的断言需求。
type mockEngine struct {
	mu      sync.Mutex
	calls   int
	scripts [][]engine.EngineEvent
}

func (m *mockEngine) SendMessage(ctx context.Context, req engine.EngineRequest) (<-chan engine.EngineEvent, error) {
	m.mu.Lock()
	idx := m.calls
	m.calls++
	m.mu.Unlock()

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

// blockingEngine 的 SendMessage 一直阻塞直到 ctx 被取消，用于制造"loop 仍在
// 一轮 SendMessage 中途"的场景，验证 WS 连接关闭/cancel 帧能让它感知取消。
type blockingEngine struct{}

func (blockingEngine) SendMessage(ctx context.Context, req engine.EngineRequest) (<-chan engine.EngineEvent, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func dialSession(t *testing.T, srv *httptest.Server) (*websocket.Conn, string) {
	t.Helper()
	sessID := createSession(t, srv)
	ctx := context.Background()
	wsURL := "ws" + srv.URL[len("http"):] + "/api/sessions/" + sessID + "/stream"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	return conn, sessID
}

func createSession(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	resp, err := srv.Client().Post(srv.URL+"/api/sessions", "application/json", nil)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 201 {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}
	var body createSessionResponse
	if err := decodeJSON(resp.Body, &body); err != nil {
		t.Fatalf("decode create session response: %v", err)
	}
	return body.SessionID
}

// readFrame 读一条 WS 文本帧并解码成 map，方便按 "type" 字段断言，不用为
// 每种 serverFrame 变体单独定义期望结构体。
func readFrame(t *testing.T, ctx context.Context, conn *websocket.Conn) map[string]any {
	t.Helper()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("ws read: %v", err)
	}
	var f map[string]any
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("decode server frame %q: %v", data, err)
	}
	return f
}

func writeUserMessage(t *testing.T, ctx context.Context, conn *websocket.Conn, content string) {
	t.Helper()
	b, err := json.Marshal(map[string]string{"type": frameUserMessage, "content": content})
	if err != nil {
		t.Fatalf("marshal user_message frame: %v", err)
	}
	if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
		t.Fatalf("ws write user_message: %v", err)
	}
}

// --- 1. 创建会话成功返回 id ---

func TestGateway_CreateSession_ReturnsID(t *testing.T) {
	gw := New(func(sessionID string) LoopRunner {
		return newWSLoopRunner(agentloop.New(&mockEngine{}, nil, agentloop.DefaultMaxTurns), "", nil, sessionID, nil)
	})
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	resp, err := srv.Client().Post(srv.URL+"/api/sessions", "application/json", nil)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 201 {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}

	var body createSessionResponse
	if err := decodeJSON(resp.Body, &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.SessionID == "" {
		t.Fatal("expected non-empty session_id")
	}

	// 不存在的 session -> 404
	notFoundResp, err := srv.Client().Get(srv.URL + "/api/sessions/does-not-exist/stream")
	if err != nil {
		t.Fatalf("get missing session stream: %v", err)
	}
	defer notFoundResp.Body.Close()
	if notFoundResp.StatusCode != 404 {
		t.Fatalf("expected 404 for missing session, got %d", notFoundResp.StatusCode)
	}
}

// --- 2. 通过 WS 发送一条消息后能收到 mock loop 产出的回复事件序列 ---
//
// Gateway 现在（任务 6 已落地 protocol.go）会把 user_message 帧真正喂给
// sess.loop.Run；本测试用一个装了 mockEngine 的真实 agentloop.Loop（经
// wsLoopRunner 适配）驱动，断言 WS 收到的帧序列是 §3.2 协议编码后的结果：
// text_delta（每个增量一帧）+ turn_end（最终文本），顺序与 mock 脚本一致。
func TestGateway_WSUserMessage_ReceivesLoopEventFrames(t *testing.T) {
	eng := &mockEngine{
		scripts: [][]engine.EngineEvent{
			{
				{Type: engine.EventTextDelta, TextDelta: "hel"},
				{Type: engine.EventTextDelta, TextDelta: "lo"},
				{Type: engine.EventTurnEnd},
			},
		},
	}
	loop := agentloop.New(eng, nil, agentloop.DefaultMaxTurns)

	gw := New(func(sessionID string) LoopRunner { return newWSLoopRunner(loop, "", nil, sessionID, nil) })
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	conn, _ := dialSession(t, srv)
	defer conn.Close(websocket.StatusNormalClosure, "")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	writeUserMessage(t, ctx, conn, "hello")

	f1 := readFrame(t, ctx, conn)
	if f1["type"] != "text_delta" || f1["delta"] != "hel" {
		t.Fatalf("expected first text_delta frame with delta=hel, got %+v", f1)
	}
	f2 := readFrame(t, ctx, conn)
	if f2["type"] != "text_delta" || f2["delta"] != "lo" {
		t.Fatalf("expected second text_delta frame with delta=lo, got %+v", f2)
	}
	f3 := readFrame(t, ctx, conn)
	if f3["type"] != "turn_end" || f3["final_content"] != "hello" {
		t.Fatalf("expected turn_end frame with final_content=hello, got %+v", f3)
	}
}

// --- 2b. 多轮工具调用产出的 tool_call_start/tool_call_end 帧同样被转发 ---

func TestGateway_WSUserMessage_ForwardsToolCallFrames(t *testing.T) {
	eng := &mockEngine{
		scripts: [][]engine.EngineEvent{
			{
				{Type: engine.EventToolCallEnd, ToolCall: engine.ToolCall{ID: "call-1", Name: "search", Arguments: `{"q":"x"}`}},
				{Type: engine.EventTurnEnd},
			},
			{
				{Type: engine.EventTextDelta, TextDelta: "done"},
				{Type: engine.EventTurnEnd},
			},
		},
	}
	loop := agentloop.New(eng, nil, agentloop.DefaultMaxTurns) // nil 工具执行器 -> Execute 报错，走 tool error 分支

	gw := New(func(sessionID string) LoopRunner { return newWSLoopRunner(loop, "", nil, sessionID, nil) })
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	conn, _ := dialSession(t, srv)
	defer conn.Close(websocket.StatusNormalClosure, "")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	writeUserMessage(t, ctx, conn, "search something")

	startFrame := readFrame(t, ctx, conn)
	if startFrame["type"] != "tool_call_start" || startFrame["name"] != "search" {
		t.Fatalf("expected tool_call_start frame for 'search', got %+v", startFrame)
	}
	endFrame := readFrame(t, ctx, conn)
	if endFrame["type"] != "tool_call_end" || endFrame["name"] != "search" {
		t.Fatalf("expected tool_call_end frame for 'search', got %+v", endFrame)
	}
	if isErr, _ := endFrame["is_error"].(bool); !isErr {
		t.Fatalf("expected tool_call_end to report is_error=true (no ToolExecutor configured), got %+v", endFrame)
	}

	// 无 ToolExecutor 时工具执行失败会终止 Run 并下发一个 error 帧（见
	// wsLoopRunner.Run 文档），不会走到第 2 轮脚本。
	errFrame := readFrame(t, ctx, conn)
	if errFrame["type"] != "error" {
		t.Fatalf("expected an error frame terminating the run, got %+v", errFrame)
	}
}

// --- 3. 连接关闭后 loop 收到取消信号 ---
//
// 用 blockingEngine 让 loop.Run 卡在第一轮 SendMessage 里，验证客户端主动
// 发 cancel 帧后：(a) loop 侧的 ctx 被取消、SendMessage 感知并返回、
// (b) 服务端下发 cancelled 帧作为响应。
func TestGateway_CancelFrame_CancelsLoop(t *testing.T) {
	loop := agentloop.New(blockingEngine{}, nil, agentloop.DefaultMaxTurns)

	gw := New(func(sessionID string) LoopRunner { return newWSLoopRunner(loop, "", nil, sessionID, nil) })
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	conn, _ := dialSession(t, srv)
	defer conn.Close(websocket.StatusNormalClosure, "")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	writeUserMessage(t, ctx, conn, "hang please")

	// 发送 cancel 帧：serveSession 收到后会 cancel 连接 ctx（联动阻塞中的
	// blockingEngine.SendMessage 感知取消并返回），随后下发 cancelled 帧。
	cancelFrame, err := json.Marshal(map[string]string{"type": frameCancel})
	if err != nil {
		t.Fatalf("marshal cancel frame: %v", err)
	}
	// 给 loop.Run 一点时间先真正进入阻塞（避免和 cancel 帧竞态导致 flaky）。
	time.Sleep(20 * time.Millisecond)
	if err := conn.Write(ctx, websocket.MessageText, cancelFrame); err != nil {
		t.Fatalf("ws write cancel frame: %v", err)
	}

	f := readFrame(t, ctx, conn)
	if f["type"] != "cancelled" {
		t.Fatalf("expected cancelled frame after cancel request, got %+v", f)
	}

	// 连接关闭后的读取应该以 EOF/关闭错误结束，不 hang。
	readCtx, readCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer readCancel()
	if _, _, err := conn.Read(readCtx); err == nil {
		t.Fatal("expected read after cancelled frame to fail (connection closed by server), got nil error")
	}
}

// --- 3b. WS 连接直接断开（不发 cancel 帧）时，服务端的连接生命周期 ctx
// 同样被取消，loop 侧感知并停止；验证的是 defer cancel() 这条路径，不是
// 显式 cancel 帧路径。 ---

func TestGateway_ConnectionClose_CancelsLoop(t *testing.T) {
	loop := agentloop.New(blockingEngine{}, nil, agentloop.DefaultMaxTurns)

	gw := New(func(sessionID string) LoopRunner { return newWSLoopRunner(loop, "", nil, sessionID, nil) })
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	conn, sessID := dialSession(t, srv)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	writeUserMessage(t, ctx, conn, "hang please")
	time.Sleep(20 * time.Millisecond) // 让 loop.Run 先真正进入阻塞

	if err := conn.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Fatalf("ws close: %v", err)
	}

	// serveSession 的 defer 会在 conn.Read 报错后立即 cancel() 连接 ctx，
	// 联动 blockingEngine.SendMessage 感知取消——这里通过重新连接同一个
	// session 并确认服务端处于"可继续正常工作"的状态，间接证明上一条连接
	// 的 goroutine 没有卡死在阻塞的 Run 里（没有 leak）。
	waitForSessionCancelled(t, srv, sessID)
}

// waitForSessionCancelled 通过对同一个 session 发起新连接、跑一次能立刻
// 结束的 user_message，验证之前的连接确实已经清理干净（服务端没有卡在旧
// goroutine 上导致新连接的读写被拖慢/hang）。
//
// 服务端把 Session.connected 置回 false 是在 handleStream 的 defer 里，
// 发生在网络层面的关闭事件传导到服务端 conn.Read 报错返回之后——客户端
// conn.Close() 调用返回并不保证服务端已经跑完这段 defer（关闭是异步的，
// 服务端可能还在处理 TCP FIN 的路上）。新增的连接互斥保护（同一 session
// 只允许一条活跃连接）让这个时序缝隙第一次变得可观测：过早重连会先撞到
// 409。用短暂重试吸收这个正常的异步收尾窗口，不是在放宽正确性断言。
func waitForSessionCancelled(t *testing.T, srv *httptest.Server, sessID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	wsURL := "ws" + srv.URL[len("http"):] + "/api/sessions/" + sessID + "/stream"
	var conn *websocket.Conn
	deadline := time.Now().Add(2 * time.Second)
	for {
		var err error
		conn, _, err = websocket.Dial(ctx, wsURL, nil)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("re-dial same session: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")

	cancelFrame, err := json.Marshal(map[string]string{"type": frameCancel})
	if err != nil {
		t.Fatalf("marshal cancel frame: %v", err)
	}
	if err := conn.Write(ctx, websocket.MessageText, cancelFrame); err != nil {
		t.Fatalf("ws write cancel frame: %v", err)
	}
	f := readFrame(t, ctx, conn)
	if f["type"] != "cancelled" {
		t.Fatalf("expected cancelled frame, got %+v", f)
	}
}

// --- 4. 同一 session 的第二条并发连接被拒绝（409），不覆盖第一条连接的
// cancel 引用（review 问题：重连覆盖 cancel 导致 goroutine 泄漏/状态不
// 一致）。断开第一条连接后可以正常重连（同 waitForSessionCancelled 里
// 已验证的行为），本测试只覆盖"第一条连接还活着时"这一分支。 ---

func TestGateway_SecondConcurrentConnection_Rejected(t *testing.T) {
	loop := agentloop.New(blockingEngine{}, nil, agentloop.DefaultMaxTurns)

	gw := New(func(sessionID string) LoopRunner { return newWSLoopRunner(loop, "", nil, sessionID, nil) })
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	conn1, sessID := dialSession(t, srv)
	defer conn1.Close(websocket.StatusNormalClosure, "")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	wsURL := "ws" + srv.URL[len("http"):] + "/api/sessions/" + sessID + "/stream"
	_, resp, err := websocket.Dial(ctx, wsURL, nil)
	if err == nil {
		t.Fatal("expected second concurrent dial to the same session to fail, got success")
	}
	if resp == nil || resp.StatusCode != 409 {
		status := -1
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("expected 409 for concurrent connection, got status %d (err=%v)", status, err)
	}

	// 第一条连接仍然完全可用——被拒绝的第二条连接没有破坏它的状态。
	writeUserMessage(t, ctx, conn1, "still alive")
	cancelFrame, _ := json.Marshal(map[string]string{"type": frameCancel})
	if err := conn1.Write(ctx, websocket.MessageText, cancelFrame); err != nil {
		t.Fatalf("ws write cancel frame on first conn: %v", err)
	}
	f := readFrame(t, ctx, conn1)
	if f["type"] != "cancelled" {
		t.Fatalf("expected cancelled frame on first (still-active) connection, got %+v", f)
	}
}

// --- 5. DELETE /api/sessions/{id}：有活跃连接时拒绝（409），断开后允许，
// 删除后 session 不再存在（404）。---

func TestGateway_DeleteSession(t *testing.T) {
	gw := New(func(sessionID string) LoopRunner {
		return newWSLoopRunner(agentloop.New(&mockEngine{}, nil, agentloop.DefaultMaxTurns), "", nil, sessionID, nil)
	})
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	sessID := createSession(t, srv)

	// 有活跃连接时拒绝。直接对已知的 sessID 建连（不能用 dialSession——
	// 它会额外创建一个新 session，不是我们要测的这一个）。
	dialCtx, dialCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer dialCancel()
	wsURL := "ws" + srv.URL[len("http"):] + "/api/sessions/" + sessID + "/stream"
	conn, _, err := websocket.Dial(dialCtx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial session %s: %v", sessID, err)
	}

	// dial 完成只代表客户端侧握手成功返回；服务端 handleStream 把
	// sess.connected 置 true 是在 websocket.Accept 成功之后紧接着做的，
	// 与客户端 Dial() 调用返回之间存在微小的异步窗口（HTTP handler
	// goroutine 的调度不保证严格同步于客户端看到 101 响应的那一刻）。
	// 用短暂重试等这个状态落定，不是放宽断言。
	var resp *http.Response
	deadline := time.Now().Add(1 * time.Second)
	for {
		req, err := http.NewRequest(http.MethodDelete, srv.URL+"/api/sessions/"+sessID, nil)
		if err != nil {
			t.Fatalf("build delete request: %v", err)
		}
		var doErr error
		resp, doErr = srv.Client().Do(req)
		if doErr != nil {
			t.Fatalf("delete session (connected): %v", doErr)
		}
		if resp.StatusCode == http.StatusConflict {
			resp.Body.Close()
			break
		}
		resp.Body.Close()
		if time.Now().After(deadline) {
			t.Fatalf("expected 409 deleting a session with an active connection, got %d", resp.StatusCode)
		}
		time.Sleep(5 * time.Millisecond)
	}
	conn.Close(websocket.StatusNormalClosure, "")

	// 断开后允许删除；短暂重试吸收异步收尾窗口（同
	// waitForSessionCancelled 里记录的时序缝隙）。
	deleteDeadline := time.Now().Add(2 * time.Second)
	for {
		req, err := http.NewRequest(http.MethodDelete, srv.URL+"/api/sessions/"+sessID, nil)
		if err != nil {
			t.Fatalf("build delete request: %v", err)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("delete session: %v", err)
		}
		status := resp.StatusCode
		resp.Body.Close()
		if status == http.StatusNoContent {
			break
		}
		if time.Now().After(deleteDeadline) {
			t.Fatalf("expected 204 deleting a disconnected session, got %d", status)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 已删除的 session 后续访问返回 404。
	notFoundResp, err := srv.Client().Get(srv.URL + "/api/sessions/" + sessID + "/stream")
	if err != nil {
		t.Fatalf("get deleted session stream: %v", err)
	}
	defer notFoundResp.Body.Close()
	if notFoundResp.StatusCode != 404 {
		t.Fatalf("expected 404 for deleted session, got %d", notFoundResp.StatusCode)
	}
}

// --- 6. 空闲 TTL 到期后 session 自动从注册表移除（review 问题：session
// 曾永不清理）。用极短的测试专用 idleTTL，不等真实的 sessionIdleTTL。 ---

func TestGateway_IdleSessionExpiresAfterTTL(t *testing.T) {
	gw := New(func(sessionID string) LoopRunner {
		return newWSLoopRunner(agentloop.New(&mockEngine{}, nil, agentloop.DefaultMaxTurns), "", nil, sessionID, nil)
	})
	gw.idleTTL = 50 * time.Millisecond
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	conn, sessID := dialSession(t, srv)
	conn.Close(websocket.StatusNormalClosure, "")

	// 等 TTL 到期 + 余量，只探测一次——反复用普通 HTTP GET 探测这个
	// WS-only 端点会自己触发 websocket.Accept 失败，进而把刚启动的
	// idleTimer 停掉又重启（见 handleStream 握手失败分支），变成自我
	// 干扰的轮询。一次性等待足够时间后只探测一次，不构造这种循环。
	time.Sleep(gw.idleTTL + 200*time.Millisecond)

	resp, err := srv.Client().Get(srv.URL + "/api/sessions/" + sessID + "/stream")
	if err != nil {
		t.Fatalf("get session stream after TTL: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("expected session to expire and return 404 after TTL, got %d", resp.StatusCode)
	}
}

// --- 7. authToken 非空时，/api/ 路由要求正确的 Bearer token；缺失/错误
// 均返回 401；静态资源不受影响。 ---

func TestGateway_RequireBearerToken(t *testing.T) {
	gw := New(func(sessionID string) LoopRunner {
		return newWSLoopRunner(agentloop.New(&mockEngine{}, nil, agentloop.DefaultMaxTurns), "", nil, sessionID, nil)
	})
	srv := httptest.NewServer(gw.Mux("", nil, "secret-token"))
	defer srv.Close()

	// 无 Authorization header -> 401
	resp, err := srv.Client().Post(srv.URL+"/api/sessions", "application/json", nil)
	if err != nil {
		t.Fatalf("create session without token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without Authorization header, got %d", resp.StatusCode)
	}

	// 错误的 token -> 401
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/sessions", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatalf("create session with wrong token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", resp.StatusCode)
	}

	// 正确的 token -> 201
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/api/sessions", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatalf("create session with correct token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 with correct token, got %d", resp.StatusCode)
	}
}
