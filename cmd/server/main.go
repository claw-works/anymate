// Command server 是 anymate 的 HTTP 入口，暴露 OpenAI Chat Completions 兼容
// 的 /v1/chat/completions，底层驱动 pi engine adapter。
package main

import (
	"log"
	"net/http"
	"time"

	"github.com/claw-works/anymate/internal/engine/pi"
	"github.com/claw-works/anymate/internal/gateway"
)

const addr = "127.0.0.1:8080"

func main() {
	eng := pi.New()
	h := gateway.NewHandler(eng)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", h.ChatCompletions)

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		// 上游 pi 子进程可能跑几十秒，不给整体请求超时，交给客户端/ctx 取消。
	}

	log.Printf("anymate server listening on http://%s", addr)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("server exited: %v", err)
	}
}
