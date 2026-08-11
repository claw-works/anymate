package gateway

import (
	"context"
	"net/http/httptest"
	"testing"

	"nhooyr.io/websocket"

	"github.com/claw-works/anymate/internal/engine"
)

// stubLoop 是骨架自检用的最小 LoopRunner 替身：不驱动任何 engine，仅用于
// 验证 Gateway 的 HTTP+WS 生命周期本身（session 创建、连接建立、关闭时
// cancel 联动）跑得通。真正驱动 agentloop.Loop 的集成测试属于任务 7。
type stubLoop struct{}

func (stubLoop) Run(ctx context.Context, userInput string, onEvent func(engine.EngineEvent)) error {
	return nil
}

func TestGateway_CreateSessionAndStream_Smoke(t *testing.T) {
	gw := New(func(sessionID string) LoopRunner { return stubLoop{} })
	srv := httptest.NewServer(gw.Mux("", nil, ""))
	defer srv.Close()

	httpClient := srv.Client()

	resp, err := httpClient.Post(srv.URL+"/api/sessions", "application/json", nil)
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
	notFoundResp, err := httpClient.Get(wsToHTTP(srv.URL) + "/api/sessions/does-not-exist/stream")
	if err != nil {
		t.Fatalf("get missing session stream: %v", err)
	}
	defer notFoundResp.Body.Close()
	if notFoundResp.StatusCode != 404 {
		t.Fatalf("expected 404 for missing session, got %d", notFoundResp.StatusCode)
	}

	// 存在的 session -> WS 升级成功；protocol.go（任务 6）把收到的帧解析
	// 为 user_message 并驱动 stubLoop.Run（不产出任何事件），随后连接保持
	// 打开直到测试主动关闭——不再是纯 echo 骨架。
	wsURL := "ws" + srv.URL[len("http"):] + "/api/sessions/" + body.SessionID + "/stream"
	conn, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}

	ctx := context.Background()
	frame := `{"type":"user_message","content":"ping"}`
	if err := conn.Write(ctx, websocket.MessageText, []byte(frame)); err != nil {
		t.Fatalf("ws write: %v", err)
	}
	// stubLoop.Run 直接返回 nil，不产出任何帧；用 cancel 帧驱动出一个
	// 确定性的 "cancelled" 回执，验证链路能来回通信而不 hang，而不是等一个
	// 永远不会到来的响应帧。
	if err := conn.Write(ctx, websocket.MessageText, []byte(`{"type":"cancel"}`)); err != nil {
		t.Fatalf("ws write cancel: %v", err)
	}
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("ws read: %v", err)
	}
	if string(data) != `{"type":"cancelled"}` {
		t.Fatalf("expected cancelled frame, got %q", data)
	}

	conn.Close(websocket.StatusNormalClosure, "")
}
