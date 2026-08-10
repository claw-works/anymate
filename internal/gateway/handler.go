package gateway

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/claw-works/anymate/internal/engine"
)

// Handler 实现 POST /api/openai/chat/completions，把请求转给 Engine，按
// stream 字段编码成非流式 JSON 或 SSE 流式响应。
type Handler struct {
	Engine engine.Engine
}

func NewHandler(e engine.Engine) *Handler {
	return &Handler{Engine: e}
}

func (h *Handler) ChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req ChatCompletionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "messages must not be empty")
		return
	}

	engReq := toEngineRequest(req)

	events, err := h.Engine.SendMessage(r.Context(), engReq)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("engine error: %v", err))
		return
	}

	id := "chatcmpl-" + fmt.Sprintf("%d", time.Now().UnixNano())
	if req.Stream {
		h.streamResponse(w, id, req.Model, events)
		return
	}
	h.nonStreamResponse(w, id, req.Model, events)
}

func toEngineRequest(req ChatCompletionRequest) engine.EngineRequest {
	messages := make([]engine.Message, 0, len(req.Messages))
	for _, m := range req.Messages {
		msg := engine.Message{
			Role:       engine.Role(m.Role),
			Content:    m.Content,
			ToolCallID: m.ToolCallID,
			Name:       m.Name,
		}
		for _, tc := range m.ToolCalls {
			msg.ToolCalls = append(msg.ToolCalls, engine.ToolCall{
				ID:        tc.ID,
				Name:      tc.Function.Name,
				Arguments: tc.Function.Arguments,
			})
		}
		messages = append(messages, msg)
	}

	tools := make([]engine.ToolDef, 0, len(req.Tools))
	for _, t := range req.Tools {
		tools = append(tools, engine.ToolDef{
			Name:        t.Function.Name,
			Description: t.Function.Description,
			Parameters:  t.Function.Parameters,
		})
	}

	return engine.EngineRequest{
		Messages: messages,
		Tools:    tools,
		Model:    req.Model,
	}
}

// nonStreamResponse 消费完整 event 流，攒出一个完整 ChatCompletionResponse。
func (h *Handler) nonStreamResponse(w http.ResponseWriter, id, model string, events <-chan engine.EngineEvent) {
	var content string
	var toolCalls []ToolCall
	var engErr error

	for ev := range events {
		switch ev.Type {
		case engine.EventTextDelta:
			content += ev.TextDelta
		case engine.EventToolCallEnd:
			toolCalls = append(toolCalls, ToolCall{
				ID:   ev.ToolCall.ID,
				Type: "function",
				Function: ToolCallFunction{
					Name:      ev.ToolCall.Name,
					Arguments: ev.ToolCall.Arguments,
				},
			})
		case engine.EventError:
			engErr = ev.Err
		}
	}

	if engErr != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("engine error: %v", engErr))
		return
	}

	finishReason := "stop"
	if len(toolCalls) > 0 {
		finishReason = "tool_calls"
	}

	resp := ChatCompletionResponse{
		ID:      id,
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   model,
		Choices: []Choice{{
			Index: 0,
			Message: ChatMessage{
				Role:      "assistant",
				Content:   content,
				ToolCalls: toolCalls,
			},
			FinishReason: finishReason,
		}},
		// pi 的 JSON 事件流带 usage 字段，这版没有转发/累计（不在本次任务
		// 范围内），先给零值，不编造数字。
		Usage: Usage{},
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		log.Printf("gateway: encode response: %v", err)
	}
}

// streamResponse 把 EngineEvent 逐个编码成 SSE chunk 写出去。
func (h *Handler) streamResponse(w http.ResponseWriter, id, model string, events <-chan engine.EngineEvent) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming not supported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	created := time.Now().Unix()
	sentRole := false
	toolCallIndex := 0
	var engErr error

	for ev := range events {
		var chunk ChatCompletionChunk
		chunk.ID = id
		chunk.Object = "chat.completion.chunk"
		chunk.Created = created
		chunk.Model = model

		delta := ChunkDelta{}
		if !sentRole {
			delta.Role = "assistant"
			sentRole = true
		}

		switch ev.Type {
		case engine.EventTextDelta:
			delta.Content = ev.TextDelta

		case engine.EventToolCallEnd:
			delta.ToolCalls = []ChunkToolCallDelta{{
				Index: toolCallIndex,
				ID:    ev.ToolCall.ID,
				Type:  "function",
				Function: &ToolCallFunctionDelta{
					Name:      ev.ToolCall.Name,
					Arguments: ev.ToolCall.Arguments,
				},
			}}
			toolCallIndex++

		case engine.EventError:
			engErr = ev.Err
			continue // 不下发部分 chunk，等循环结束统一处理错误

		default:
			continue // tool_call_delta 等这版不下发独立 chunk，见类型注释
		}

		chunk.Choices = []ChunkChoice{{Index: 0, Delta: delta, FinishReason: nil}}
		writeSSE(w, chunk)
		flusher.Flush()
	}

	if engErr != nil {
		// SSE 已经开始下发，不能再改 HTTP 状态码；按 OpenAI 客户端习惯，把
		// 错误信息作为最后一个 chunk 的 content 带出去，方便调用方看到。
		errChunk := ChatCompletionChunk{
			ID: id, Object: "chat.completion.chunk", Created: created, Model: model,
			Choices: []ChunkChoice{{Index: 0, Delta: ChunkDelta{Content: fmt.Sprintf("[engine error: %v]", engErr)}}},
		}
		writeSSE(w, errChunk)
		flusher.Flush()
	}

	finish := "stop"
	if toolCallIndex > 0 {
		finish = "tool_calls"
	}
	finalChunk := ChatCompletionChunk{
		ID: id, Object: "chat.completion.chunk", Created: created, Model: model,
		Choices: []ChunkChoice{{Index: 0, Delta: ChunkDelta{}, FinishReason: &finish}},
	}
	writeSSE(w, finalChunk)
	flusher.Flush()

	fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
}

func writeSSE(w http.ResponseWriter, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		log.Printf("gateway: marshal chunk: %v", err)
		return
	}
	fmt.Fprintf(w, "data: %s\n\n", b)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{"message": msg, "type": "engine_error"},
	})
}
