// server.go 实现 Gateway：agent loop 的 Web/WS 网关骨架。与 handler.go 里
// 现有的 OpenAI 兼容层（无状态、单轮）并存，不替换、不复用其类型——Gateway
// 面向的是有状态的多轮 session + WebSocket 长连接，两套“gateway”概念各管
// 各的路由，一起挂在同一个 http.ServeMux 上，由同一个进程监听（见
// cmd/anymate-gateway/main.go，2026-08-10 合并前曾各自拥有独立可执行入口）。
//
// 消息帧编解码（§3.1/3.2 协议）、把 agentloop.Loop 接到 WS 连接上的适配层
// 均在 protocol.go 中实现；本文件只负责连接生命周期（accept、注册、关闭时
// 取消）+ 按帧 Kind 分流调用，不重复定义帧格式。
package gateway

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"nhooyr.io/websocket"

	"github.com/claw-works/anymate/internal/engine"
)

// sessionIdleTTL 是一个 session 在“没有活跃 WS 连接”状态下，服务端愿意
// 保留其历史/状态的最长时间——超时后从 g.sessions 中移除，释放内存
// （review 发现的问题：session 曾永不清理，长期运行会无限增长）。计时器
// 只在“连接断开的那一刻”启动，只要连接还挂着就不会触发；重新连接
// （handleStream 命中已存在的 session）会停掉计时器，回到“有活跃连接”
// 状态。30 分钟是给用户短暂断网重连留够余量，同时避免真正废弃的 session
// 无限期占用内存。
const sessionIdleTTL = 30 * time.Minute

// LoopRunner 是 Gateway 依赖的最小 agent loop 接口，解耦对
// internal/agentloop 具体实现的编译期依赖（该包由另一个任务落地）。
// *agentloop.Loop 只需实现这一个方法即可满足本接口。
//
// Run 执行一次“喂一条用户消息 -> 驱动 loop 直到 turn_end/error/cancelled”
// 的完整流程，通过 onEvent 回调把 loop 内部产生的每个 engine.EngineEvent
// 实时上抛给调用方（Gateway 负责把这些事件编码成 WS 帧转发给 client）。
// ctx 取消时 Run 必须停止推进并返回 ctx.Err()（或包装后的错误），不 panic。
type LoopRunner interface {
	Run(ctx context.Context, userInput string, onEvent func(engine.EngineEvent)) error
}

// LoopFactory 为每个新 session 构造一个独立的 LoopRunner 实例（session 之间
// 不共享对话历史）。sessionID 是 handleCreateSession 生成的 session 标识，
// 在 loop 构造时就传入而不是事后设置——agentmate 集成（context pack 注入 /
// memory 事件写回，见 protocol.go 的 wsLoopRunner）需要一个稳定的
// scope_key，构造时确定比允许后续变更更简单，也没有任何调用方需要"先造
// runner 再换 session id"这种用法。
type LoopFactory func(sessionID string) LoopRunner

// Session 是一个会话的服务端状态：对应一个 LoopRunner 实例 + 当前连接的
// 取消函数（无连接时为 nil）+ 空闲过期计时器（无活跃连接时为非 nil）。
type Session struct {
	ID   string
	loop LoopRunner

	mu        sync.Mutex
	cancel    context.CancelFunc // 当前 WS 连接绑定的 ctx cancel，用于连接关闭/cancel 帧联动 loop；有活跃连接时非 nil
	connected bool               // 当前是否有活跃 WS 连接——用于拒绝同一 session 的并发第二连接
	idleTimer *time.Timer        // 无活跃连接期间的过期计时器；有活跃连接时为 nil（见 sessionIdleTTL）
}

// Gateway 承载 session 注册表和 HTTP/WS 路由。
type Gateway struct {
	newLoop LoopFactory

	mu       sync.Mutex
	sessions map[string]*Session

	// idleTTL 是 sessionIdleTTL 的实例级副本，测试用小值覆盖以避免真实
	// 等待 30 分钟；生产路径始终使用 New 设置的 sessionIdleTTL 默认值。
	idleTTL time.Duration
}

// New 构造一个 Gateway。newLoop 在每次 POST /api/sessions 时调用一次，
// 为新 session 生产一个全新的 LoopRunner（各自独立的历史/状态）。
func New(newLoop LoopFactory) *Gateway {
	return &Gateway{
		newLoop:  newLoop,
		sessions: make(map[string]*Session),
		idleTTL:  sessionIdleTTL,
	}
}

// deleteSession 从注册表移除一个 session，供空闲 TTL 到期和显式 DELETE
// 请求共用。删除前不需要额外清理 loop 内部状态——LoopRunner/memAgentSession
// 都是纯内存对象，随 map 里最后一个引用消失被 GC 回收，没有外部资源
// （文件描述符、goroutine）需要显式释放：loop.Run 只在连接存续期间的
// goroutine 里跑，连接已经关闭意味着相关 goroutine 早已退出（serveSession
// 的 runWG.Wait() 保证这一点）。
func (g *Gateway) deleteSession(id string) {
	g.mu.Lock()
	sess, ok := g.sessions[id]
	if ok {
		delete(g.sessions, id)
	}
	g.mu.Unlock()
	if !ok {
		return
	}
	sess.mu.Lock()
	if sess.idleTimer != nil {
		sess.idleTimer.Stop()
		sess.idleTimer = nil
	}
	sess.mu.Unlock()
}

// Mux 构造注册好路由的 http.ServeMux，调用方（cmd/anymate-gateway/main.go）
// 负责把它包进 http.Server 并显式绑定 127.0.0.1:<port>——Gateway 本身不做
// 网络监听，只负责路由和业务逻辑，绑定地址的安全约束由调用方落实。
//
// staticDir 是 Web UI 静态资源目录（index.html/app.js/styles.css，见
// notes 里 Task 8 的产出），挂在 "GET /" 上兜底所有未匹配到 /api/* 的
// 请求。传空字符串时不注册静态路由（比如测试场景不需要真实静态资源，避免
// 因目录不存在而在意料之外的路径上返回 404 掩盖真正的路由问题）。
//
// chatHandler 非 nil 时额外注册 "POST /api/openai/chat/completions"（handler.go
// 里的无状态单轮 OpenAI 兼容层），与本 Gateway 的有状态多轮 session 路由
// 共用同一个 http.ServeMux/进程——两者概念上仍是各管各的（不共享类型、不
// 复用 session 状态），只是不再拆成两个可执行入口分别监听。传 nil 时不
// 注册该路由（比如测试场景只关心 WS session 路由）。
//
// 路径按 provider 分组在 /api/<provider>/... 下（2026-08-10 由 /v1/chat/completions
// 迁移而来），为后续 /api/openai/responses、/api/anthropic/... 等兼容层预留空间。
//
// authToken 非空时，对 /api/ 下所有路由要求 "Authorization: Bearer
// <authToken>"（缺失/不匹配返回 401）；GET / 静态资源不受影响（Web UI
// 本身不需要认证，真正的攻击面是能创建 session/驱动 pi 子进程的 API）。
// 传空字符串表示不启用认证——README 里"只绑 127.0.0.1"的默认部署形态下，
// 本机其它进程原本就能连接，不强制认证不改变实际风险面；一旦通过反向代理
// 对外暴露（见 claw-works-ops 的部署方式），必须设置 ANYMATE_API_TOKEN。
//
// 返回类型是 http.Handler（不是 *http.ServeMux）：启用认证时返回值是包了
// 一层中间件的 requireBearerToken 结果，调用方（httptest.NewServer /
// http.Server.Handler）本身就只需要 http.Handler 接口，不依赖具体类型。
func (g *Gateway) Mux(staticDir string, chatHandler *Handler, authToken string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/sessions", g.handleCreateSession)
	mux.HandleFunc("GET /api/sessions/{id}/stream", g.handleStream)
	mux.HandleFunc("DELETE /api/sessions/{id}", g.handleDeleteSession)
	if chatHandler != nil {
		mux.HandleFunc("POST /api/openai/chat/completions", chatHandler.ChatCompletions)
	}
	if staticDir != "" {
		mux.Handle("GET /", http.FileServer(http.Dir(staticDir)))
	}
	if authToken == "" {
		return mux
	}
	return requireBearerToken(mux, authToken)
}

// requireBearerToken 包一层中间件：只拦截 /api/ 前缀的请求（静态 Web UI
// 不受影响），要求 "Authorization: Bearer <token>" 完全匹配。用常量时间
// 比较（crypto/subtle）避免时序侧信道泄露 token——即使部署形态是本机
// 127.0.0.1，也不给这个廉价的加固打折扣。
func requireBearerToken(next http.Handler, token string) http.Handler {
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		got := []byte(r.Header.Get("Authorization"))
		if len(got) != len(want) || subtle.ConstantTimeCompare(got, want) != 1 {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type createSessionRequest struct {
	Model string          `json:"model,omitempty"`
	Tools json.RawMessage `json:"tools,omitempty"` // 具体 ToolDef 解析留给任务 6/工具分流任务
}

type createSessionResponse struct {
	SessionID string `json:"session_id"`
}

func (g *Gateway) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	// 请求体允许为空；非空时必须是合法 JSON。
	if r.ContentLength != 0 {
		var req createSessionRequest
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid JSON body"}`, http.StatusBadRequest)
			return
		}
	}

	id := newSessionID()
	sess := &Session{ID: id, loop: g.newLoop(id)}

	g.mu.Lock()
	g.sessions[id] = sess
	g.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(createSessionResponse{SessionID: id})
}

// handleDeleteSession 显式销毁一个 session：拒绝仍有活跃连接的 session
// （客户端应该先断开连接，或者让服务端的空闲 TTL 自然回收），否则直接从
// 注册表移除。这条 API 存在的意义是让客户端能在“确定不再需要这个 session”
// 时立刻释放内存，不必等 sessionIdleTTL 到期——TTL 是兜底防线，不是唯一
// 回收手段。
func (g *Gateway) handleDeleteSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	g.mu.Lock()
	sess, ok := g.sessions[id]
	g.mu.Unlock()
	if !ok {
		http.Error(w, `{"error":"session not found"}`, http.StatusNotFound)
		return
	}

	sess.mu.Lock()
	connected := sess.connected
	sess.mu.Unlock()
	if connected {
		http.Error(w, `{"error":"session has an active connection, disconnect first"}`, http.StatusConflict)
		return
	}

	g.deleteSession(id)
	w.WriteHeader(http.StatusNoContent)
}

func (g *Gateway) handleStream(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	g.mu.Lock()
	sess, ok := g.sessions[id]
	g.mu.Unlock()
	if !ok {
		http.Error(w, `{"error":"session not found"}`, http.StatusNotFound)
		return
	}

	// 拒绝同一 session 的并发第二连接，而不是静默覆盖 sess.cancel（review
	// 发现的问题：旧写法会丢失第一条连接的 cancel 引用，导致它在还没退出
	// 时无法再被 cancel 帧/新连接联动关闭，造成 goroutine 泄漏/状态不一致）。
	// 断线重连（旧连接已经通过 defer 把 connected 置回 false）仍然允许——
	// 这里判断的是“当前有没有一条活跃连接”，不是“这个 session 有没有连接过”。
	sess.mu.Lock()
	if sess.connected {
		sess.mu.Unlock()
		http.Error(w, `{"error":"session already has an active connection"}`, http.StatusConflict)
		return
	}
	sess.connected = true
	if sess.idleTimer != nil {
		sess.idleTimer.Stop()
		sess.idleTimer = nil
	}
	sess.mu.Unlock()

	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		// websocket.Accept 失败时已经自己写好了 HTTP 错误响应。上面已经
		// 把 connected 置 true 并停掉了 idleTimer（乐观地假设握手会成功）
		// ——握手失败时必须对称地回退：connected 置回 false，并重新起一个
		// idleTimer，否则这个 session 会永远不再被 TTL 清理（旧计时器已被
		// Stop，这里不补上新的就再也没有人启动它）。
		log.Printf("gateway: ws accept failed for session %s: %v", id, err)
		sess.mu.Lock()
		sess.connected = false
		sess.idleTimer = time.AfterFunc(g.idleTTL, func() {
			g.deleteSession(id)
		})
		sess.mu.Unlock()
		return
	}

	// 连接生命周期的 ctx：连接关闭（对端断开/读写出错）或收到 cancel 帧都
	// 通过它联动当前 loop.Run 的取消，不需要 loop 关心 WS 细节。
	//
	// cancel() 必须在“serveSession 的读循环检测到连接已经关闭”那一刻立即
	// 调用，不能推迟到 serveSession 返回之后（比如只放在本函数末尾的
	// defer 里）——serveSession 自己的 defer runWG.Wait() 会等所有
	// user_message 触发的 loop.Run goroutine 退出才返回，而这些 goroutine
	// 正是靠这个 ctx 被 cancel 才能感知“连接已断”并退出（典型场景：
	// blockingEngine 卡在 SendMessage 里等 ctx.Done()）。如果 cancel 只在
	// serveSession 返回后才执行，就会死锁：runWG.Wait() 等 goroutine 退出，
	// goroutine 等 cancel()，cancel() 等 serveSession 返回——三者互相卡住。
	// 用 sync.OnceFunc 包一层，保证 cancel 帧路径（serveSession 内部主动
	// 调用）和读错误路径（下面 defer）无论谁先触发都只真正 cancel 一次，
	// 避免 context 包本身对重复 cancel 调用的告警噪音（虽然重复调用本身
	// 是安全的，OnceFunc 只是让调用点不需要关心这件事）。
	ctx, cancelFn := context.WithCancel(r.Context())
	cancel := sync.OnceFunc(cancelFn)
	sess.mu.Lock()
	sess.cancel = cancel
	sess.mu.Unlock()

	defer func() {
		cancel() // 兜底：serveSession 因为其它原因返回时确保 ctx 已取消
		sess.mu.Lock()
		sess.cancel = nil
		sess.connected = false
		// 连接刚断开，启动空闲 TTL：超时仍未见新连接（idleTimer 引用
		// 未被下一次 handleStream 停掉）就从注册表删除，回收内存（review
		// 发现的问题：session 曾永不清理）。用 AfterFunc 而不是在这里
		// sleep——不能让这个 defer/handleStream 长期占用 goroutine。
		sess.idleTimer = time.AfterFunc(g.idleTTL, func() {
			g.deleteSession(id)
		})
		sess.mu.Unlock()
		_ = conn.CloseNow()
	}()

	g.serveSession(ctx, cancel, conn, sess)
}

// serveSession 是连接处理主循环：解析每条 client 帧（user_message /
// tool_result / register_tools / cancel），驱动 sess.loop.Run，把过程中
// 产出的 server→client 帧写回连接。帧编解码本身在 protocol.go 中实现，这里
// 只负责按 Kind 分流 + 生命周期（accept -> 循环处理 -> 关闭时取消联动）。
//
// user_message 触发的 loop.Run 在独立 goroutine 里跑，不阻塞本函数的读
// 循环——否则一个仍在处理中的 Run（比如卡在 engine.SendMessage 里）会让
// 主循环没法及时读到随后而来的 cancel 帧，白白丢失"用户取消"这个终止条件。
// runWG 保证 serveSession 返回前等所有已发起的 Run goroutine 收尾（它们都
// 绑定同一个连接 ctx，ctx 一旦被取消/连接关闭就会尽快返回），避免 goroutine
// 泄漏或在连接已关闭后仍尝试写帧。
//
// cancel 参数：读循环一旦检测到连接已经关闭（读错误/EOF），必须立即调用
// cancel() 再返回，不能留给调用方在 serveSession 返回之后才做——否则会
// 死锁，见 handleStream 里 ctx/cancel 构造处的详细说明。
func (g *Gateway) serveSession(ctx context.Context, cancel context.CancelFunc, conn *websocket.Conn, sess *Session) {
	sc := newSafeConn(conn)

	if binder, ok := sess.loop.(connBinder); ok {
		binder.bindConn(sc)
		defer binder.bindConn(nil)
	}

	var runWG sync.WaitGroup
	defer runWG.Wait()

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			cancel() // 见函数文档：必须在这里立即 cancel，不能推迟
			if errors.Is(err, context.Canceled) {
				return
			}
			var closeErr websocket.CloseError
			if errors.As(err, &closeErr) {
				return // 对端正常关闭
			}
			log.Printf("gateway: ws read error on session %s: %v", sess.ID, err)
			return
		}

		frame, err := decodeClientFrame(data)
		if err != nil {
			g.writeErrorFrame(ctx, sc, sess.ID, errCodeInternal, err.Error())
			continue // 一条帧解析失败不足以判连接死掉，继续读下一条
		}

		switch frame.Kind {
		case frameUserMessage:
			// wsLoopRunner（真正驱动 agentloop.Loop 的实现）通过
			// connBinder 直接编码写帧，onEvent 不使用（见 protocol.go）；
			// 不满足 connBinder 的简单 LoopRunner 实现（比如测试用的
			// mockLoop）没有 conn 引用，只能通过 onEvent 回调上抛
			// engine.EngineEvent，这里负责把它们编码转发——两条路径二选
			// 一，不会重复下发。loop.Run 本身的返回值（ctx 取消 vs 其它
			// 错误）已经在各自实现内分流下发了对应帧，这里不重复下发。
			onEvent := func(ev engine.EngineEvent) {
				g.forwardEngineEvent(ctx, sc, sess.ID, ev)
			}
			if _, bound := sess.loop.(connBinder); bound {
				onEvent = nil // wsLoopRunner 自己编码写帧，不需要这条回调路径
			}
			content := frame.UserMessage
			runWG.Add(1)
			go func() {
				defer runWG.Done()
				if err := sess.loop.Run(ctx, content, onEvent); err != nil && ctx.Err() == nil {
					// 非取消原因的错误：wsLoopRunner 已经在内部下发过
					// error 帧；走 onEvent 路径（mockLoop 等）的实现没有
					// 这个职责，这里补一条兜底 error 帧，避免 client 端
					// 收不到任何错误信号就静默卡住。
					if _, bound := sess.loop.(connBinder); !bound {
						g.writeErrorFrame(ctx, sc, sess.ID, errCodeInternal, err.Error())
					}
				}
			}()

		case frameRegisterTools:
			setter, ok := sess.loop.(toolSetter)
			if !ok {
				g.writeErrorFrame(ctx, sc, sess.ID, errCodeInternal, "current loop runner does not implement toolSetter")
				continue
			}
			setter.setTools(toEngineToolDefs(frame.Tools))

		case frameToolResult:
			// client-side 工具派发（loop 状态机里 dispatchToClient 分支）
			// 还未落地——当前 agentloop.Loop 只有 server-side ToolExecutor，
			// 没有等待远端 tool_result 的通道（见 notes/01-design.md §4）。
			// 不假装支持：明确告知 client 当前不支持，而不是静默吞掉。
			g.writeErrorFrame(ctx, sc, sess.ID, errCodeInternal, "client-side tool dispatch not implemented yet")

		case frameCancel:
			// 先用连接的根 context（r.Context()，这里传入的 ctx 就是它的
			// 派生 ctx——取消前依然 Done()==false）写 cancelled 帧，再
			// cancel()：顺序不能反，cancel() 之后 ctx 立即变为 Done，用它
			// 写帧会因为 "context canceled" 直接失败，client 就收不到任何
			// 确认帧了。
			g.writeCancelledFrame(ctx, sc, sess.ID)
			sess.mu.Lock()
			cancel := sess.cancel
			sess.mu.Unlock()
			if cancel != nil {
				cancel()
			}
			return
		}
	}
}

// connBinder 是 wsLoopRunner 提供的可选能力：把当前 WS 连接（经 safeConn
// 包装，统一并发写入的互斥）绑定进去，供 Run 内部编码写帧。用接口断言而
// 不是把 bindConn 塞进 LoopRunner，是为了不强迫所有 LoopRunner 实现（比如
// 测试用的 stubLoop）都要感知 WS 连接细节。
type connBinder interface {
	bindConn(conn *safeConn)
}

// toolSetter 是 wsLoopRunner 提供的可选能力：接收 client 上报的
// register_tools。同 connBinder，用接口断言解耦。
type toolSetter interface {
	setTools(tools []engine.ToolDef)
}

func toEngineToolDefs(defs []registeredToolDef) []engine.ToolDef {
	out := make([]engine.ToolDef, 0, len(defs))
	for _, d := range defs {
		out = append(out, engine.ToolDef{
			Name:        d.Name,
			Description: d.Description,
			Parameters:  d.Parameters,
		})
	}
	return out
}

func (g *Gateway) writeErrorFrame(ctx context.Context, sc *safeConn, sessionID, code, message string) {
	if err := sc.writeFrame(ctx, errorFrame(code, message)); err != nil {
		log.Printf("gateway: write error frame for session %s: %v", sessionID, err)
	}
}

func (g *Gateway) writeCancelledFrame(ctx context.Context, sc *safeConn, sessionID string) {
	if err := sc.writeFrame(ctx, cancelledFrame()); err != nil {
		log.Printf("gateway: write cancelled frame for session %s: %v", sessionID, err)
	}
}

// forwardEngineEvent 把一个 engine.EngineEvent 编码成 §3.2 帧写回连接，供
// 不满足 connBinder 的简单 LoopRunner 实现（走 onEvent 回调路径）使用。
// engine.EngineEvent 没有 tool_call_start 的区分（只有 end），所以这条路径
// 天然只产出 tool_call_end，不臆造一个 start 帧。
func (g *Gateway) forwardEngineEvent(ctx context.Context, sc *safeConn, sessionID string, ev engine.EngineEvent) {
	var frame serverFrame
	switch ev.Type {
	case engine.EventTextDelta:
		frame = textDeltaFrame(ev.TextDelta)
	case engine.EventToolCallDelta:
		return // 同 wsLoopRunner 路径：协议未定义独立帧，不编造。
	case engine.EventToolCallEnd:
		// engine.EngineEvent 这一层的 EventToolCallEnd 只表示"模型请求了
		// 一次工具调用"（ev.ToolCall 是请求参数，不是执行结果——engine 本身
		// 不执行工具）。对齐 §3.2，这是"server 端模型决定调用一个 client-side
		// 工具，推给 client 执行"的 tool_call 帧，不是已经有结果的
		// tool_call_end（那个只在 agentloop 真正执行完工具后才产生，走的
		// 是 wsLoopRunner/connBinder 路径，不会到这里）。
		frame = toolCallFrame(ev.ToolCall.ID, ev.ToolCall.Name, ev.ToolCall.Arguments)
	case engine.EventTurnEnd:
		frame = turnEndFrame("")
	case engine.EventError:
		msg := ""
		if ev.Err != nil {
			msg = ev.Err.Error()
		}
		frame = errorFrame(errCodeEngine, msg)
	default:
		log.Printf("gateway: unknown engine event type %q for session %s", ev.Type, sessionID)
		return
	}

	if err := sc.writeFrame(ctx, frame); err != nil {
		log.Printf("gateway: write forwarded frame for session %s: %v", sessionID, err)
	}
}
