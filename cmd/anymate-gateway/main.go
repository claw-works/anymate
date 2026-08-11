// Command anymate-gateway 是 anymate 的唯一 HTTP 入口：把 pi engine
// adapter 同时接到两套并存的路由上——有状态多轮 WS 会话
// （/api/sessions、/api/sessions/{id}/stream + 静态 Web UI）和无状态单轮
// 的 OpenAI 兼容 REST 层（POST /api/openai/chat/completions）。两者共享同一个
// engine.Engine 实例，但不共享会话状态/类型，各自的语义仍按 handler.go /
// server.go 中各自的文档说明处理。
//
// 2026-08-10 之前，REST 层曾拆在独立的 cmd/server（默认端口 8080）里跑
// 一个独立进程；已合并进本入口，不再需要单独启动 cmd/server。
//
// 安全约束：只绑定 127.0.0.1，不接受绑定到 0.0.0.0 或其它网卡地址——这是
// 有意的限制，不是可配置项。需要对外暴露必须走独立的、经过认证方案确认的
// 反向代理层（参考 claw-works-ops 的 Caddy 部署方式），不在本进程里做。
package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/claw-works/anymate/internal/agentloop"
	"github.com/claw-works/anymate/internal/agentmate"
	"github.com/claw-works/anymate/internal/engine"
	"github.com/claw-works/anymate/internal/engine/pi"
	"github.com/claw-works/anymate/internal/gateway"
)

// defaultPort 沿用原 cmd/anymate-gateway 的端口，避免影响已有客户端配置。
const defaultPort = "8090"

func main() {
	var (
		port      = flag.String("port", envOr("ANYMATE_GATEWAY_PORT", defaultPort), "监听端口，仅绑定 127.0.0.1")
		staticDir = flag.String("web-dir", envOr("ANYMATE_WEB_DIR", "web"), "Web UI 静态资源目录（index.html/app.js/styles.css）")
		model     = flag.String("model", os.Getenv("ANYMATE_MODEL"), "传给 engine 的模型标识，留空则使用 engine 默认")
	)
	flag.Parse()

	addr := "127.0.0.1:" + *port

	// agentmate 是可选依赖：AGENTMATE_URL/AGENTMATE_API_KEY 未配置时
	// agentmate.New 返回 nil，wsLoopRunner 据此跳过 context pack 注入和
	// memory 事件写回——本地开发/测试不需要一个真实的 agentmate 实例才能
	// 跑起来。配置来源固定走 env（不加 flag）：这是部署期凭证，不是每次
	// 启动都可能变的运行参数。
	amClient := agentmate.New(os.Getenv("AGENTMATE_URL"), os.Getenv("AGENTMATE_API_KEY"))
	if amClient == nil {
		log.Printf("anymate-gateway: AGENTMATE_URL/AGENTMATE_API_KEY not set, agentmate integration disabled")
	}

	eng := pi.New()
	newLoop := func(sessionID string) gateway.LoopRunner {
		loop := agentloop.New(eng, nil, agentloop.DefaultMaxTurns)
		return gateway.NewWSLoopRunner(loop, *model, nil, sessionID, amClient)
	}

	gw := gateway.New(newLoop)
	chatHandler := gateway.NewHandler(eng)

	srv := &http.Server{
		Addr:              addr,
		Handler:           gw.Mux(*staticDir, chatHandler),
		ReadHeaderTimeout: 10 * time.Second,
		// WS 连接和 loop.Run 可能持续较久（多轮工具调用 + pi 子进程），不给
		// 整体请求/连接超时，取消交给 client 的 cancel 帧或连接断开。
		// /api/openai/chat/completions 的单轮请求同样可能跑几十秒（pi 子进程），
		// 不额外加超时，理由与上面一致。
	}

	log.Printf("anymate-gateway listening on http://%s (web-dir=%q, chat-completions=/api/openai/chat/completions)", addr, *staticDir)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("anymate-gateway exited: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

var _ engine.Engine = (*pi.Adapter)(nil) // 编译期确认 pi.Adapter 满足 engine.Engine
