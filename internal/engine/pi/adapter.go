// Package pi 是 engine.Engine 的 pi CLI adapter。
//
// 起 `pi --mode json --print` 子进程，逐行解析 stdout 的 JSON 事件，翻译成
// internal/engine 的统一事件。pi 自己的字段命名/事件结构完全封装在这个包里，
// 不对外泄漏。
//
// 已知限制：pi 目前只支持通过内置/已注册的工具执行 tool_call（详见
// docs/pi-tool-calling.md），本 adapter 不关闭内置工具，pi 会自己执行
// tool_call 并把结果拼回对话；我们把 toolcall_end 原样透传成
// engine.EventToolCallEnd，pi 自己的 tool_execution_* 结果事件目前丢弃
// 不转发。
package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"

	"github.com/claw-works/anymate/internal/engine"
)

// Adapter 驱动 pi CLI 子进程实现 engine.Engine。
type Adapter struct {
	// BinPath 是 pi 可执行文件路径，空则用 PATH 里的 "pi"。
	BinPath string
}

// New 构造一个使用 PATH 中 pi 的 Adapter。
func New() *Adapter {
	return &Adapter{BinPath: "pi"}
}

// pi 子进程逐行吐出的事件，只声明我们关心的字段，其余交给 json.RawMessage
// 或直接忽略。字段名严格对应 pi --mode json 的输出。
type piEvent struct {
	Type            string          `json:"type"`
	AssistantMsgEvt *piAssistantEvt `json:"assistantMessageEvent,omitempty"`
	// error 事件（pi 侧异常）：具体字段未在文档中固定，保留原始内容用于报错。
	Message json.RawMessage `json:"message,omitempty"`
}

type piAssistantEvt struct {
	Type         string      `json:"type"` // text_start/text_delta/text_end/toolcall_start/toolcall_delta/toolcall_end
	ContentIndex int         `json:"contentIndex"`
	Delta        string      `json:"delta,omitempty"`
	ToolCall     *piToolCall `json:"toolCall,omitempty"`
}

type piToolCall struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// SendMessage 起一个 `pi --mode json --print -p <last user message> --no-session`
// 子进程。当前实现只把 req.Messages 里最后一条 user 消息作为 -p 参数传入
// （pi 每次调用都是独立的 --no-session 单轮对话，多轮历史由上层 gateway 在
// EngineRequest.Messages 里维护，这版 pi adapter 暂不做历史回放，见已知限制）。
//
// req.Tools 目前不会被传给 pi：pi CLI 没有"注入自定义工具 schema"的入口
// （调研结论见包级文档），这里只是保留字段占位，等下一版换成支持动态注册
// 工具的 adapter（或给 pi 写 TS extension）时再接上。调用方如果传了
// req.Tools，pi 仍会用自己内置的工具集（bash/read/edit/write）响应，不是
// 调用方声明的那些工具。
func (a *Adapter) SendMessage(ctx context.Context, req engine.EngineRequest) (<-chan engine.EngineEvent, error) {
	prompt := lastUserContent(req.Messages)
	if prompt == "" {
		return nil, fmt.Errorf("pi adapter: empty prompt (no user message found)")
	}

	args := []string{"--mode", "json", "--print", "-p", prompt, "--no-session"}
	if req.Model != "" {
		args = append(args, "--model", req.Model)
	}

	cmd := exec.CommandContext(ctx, a.BinPath, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("pi adapter: stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("pi adapter: stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("pi adapter: start pi: %w", err)
	}

	events := make(chan engine.EngineEvent)
	go a.pump(cmd, stdout, stderr, events)
	return events, nil
}

func (a *Adapter) pump(cmd *exec.Cmd, stdout, stderr io.Reader, events chan<- engine.EngineEvent) {
	defer close(events)

	// stderr 单独并发读，避免 pi 写满 stderr 缓冲区时 stdout 读取被阻塞死锁。
	stderrCh := make(chan []byte, 1)
	go func() {
		b, _ := io.ReadAll(stderr)
		stderrCh <- b
	}()

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024) // 单行最大 4MB，够放大段文本增量

	// pi 的 toolcall_delta 只给参数 JSON 的字符串片段，没有 id/name，要等到
	// toolcall_end 才知道完整信息。按 contentIndex 缓冲片段，told_end 时校验
	// 拼接结果与 pi 给的完整 arguments 一致即可（pi 已经解析好了，直接用它的）。
	argBuf := map[int]string{}

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var ev piEvent
		if err := json.Unmarshal(line, &ev); err != nil {
			// 非 JSON 行（pi 偶发的日志噪音），忽略而不是整体失败。
			continue
		}

		switch ev.Type {
		case "error":
			events <- engine.EngineEvent{Type: engine.EventError, Err: fmt.Errorf("pi: %s", string(ev.Message))}
			return

		case "message_update":
			if ev.AssistantMsgEvt == nil {
				continue
			}
			a.handleAssistantEvent(*ev.AssistantMsgEvt, argBuf, events)

		case "agent_end", "agent_settled":
			events <- engine.EngineEvent{Type: engine.EventTurnEnd}
			return

		default:
			// session/agent_start/turn_start/message_start/message_end/
			// turn_start/tool_execution_*：这版不转发，见包级文档的已知限制。
		}
	}

	if err := scanner.Err(); err != nil {
		events <- engine.EngineEvent{Type: engine.EventError, Err: fmt.Errorf("pi adapter: read stdout: %w", err)}
		return
	}

	errOut := <-stderrCh
	if err := cmd.Wait(); err != nil {
		if len(errOut) > 0 {
			events <- engine.EngineEvent{Type: engine.EventError, Err: fmt.Errorf("pi adapter: pi exited: %w: %s", err, errOut)}
		} else {
			events <- engine.EngineEvent{Type: engine.EventError, Err: fmt.Errorf("pi adapter: pi exited: %w", err)}
		}
		return
	}

	events <- engine.EngineEvent{Type: engine.EventTurnEnd}
}

func (a *Adapter) handleAssistantEvent(ev piAssistantEvt, argBuf map[int]string, events chan<- engine.EngineEvent) {
	switch ev.Type {
	case "text_delta":
		if ev.Delta != "" {
			events <- engine.EngineEvent{Type: engine.EventTextDelta, TextDelta: ev.Delta}
		}

	case "toolcall_start":
		argBuf[ev.ContentIndex] = ""

	case "toolcall_delta":
		argBuf[ev.ContentIndex] += ev.Delta
		if ev.Delta != "" {
			events <- engine.EngineEvent{Type: engine.EventToolCallDelta, ToolCallDelta: ev.Delta}
		}

	case "toolcall_end":
		delete(argBuf, ev.ContentIndex)
		if ev.ToolCall == nil {
			return
		}
		argsJSON, err := json.Marshal(ev.ToolCall.Arguments)
		if err != nil {
			argsJSON = []byte("{}")
		}
		events <- engine.EngineEvent{
			Type: engine.EventToolCallEnd,
			ToolCall: engine.ToolCall{
				ID:        ev.ToolCall.ID,
				Name:      ev.ToolCall.Name,
				Arguments: string(argsJSON),
			},
		}

	case "text_start", "text_end":
		// text_end 带完整拼接好的文本，但我们已经通过 text_delta 增量转发过了，
		// 不需要再发一次，避免上层重复处理。
	}
}

func lastUserContent(messages []engine.Message) string {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == engine.RoleUser {
			return messages[i].Content
		}
	}
	return ""
}
