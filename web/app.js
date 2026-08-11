// app.js -- 极简单页对话前端。
//
// 协议对齐 internal/gateway/protocol.go（不是任务描述里写的猜测版本）：
//   1. POST /api/sessions            -> { session_id }
//   2. WS   /api/sessions/{id}/stream
//      client -> server: { type: "user_message", content }
//                { type: "cancel" }
//      server -> client: { type: "text_delta", delta }
//                { type: "tool_call_start", tool_call_id, name }
//                { type: "tool_call_end", tool_call_id, name, result, is_error }
//                { type: "tool_call", tool_call_id, function: {name, arguments} }
//                { type: "turn_end", final_content }
//                { type: "error", code, message }
//                { type: "cancelled" }
//
// register_tools / tool_result 帧服务端尚未真正支持（当前 gateway 对
// tool_result 直接回一个 error 帧），前端不发送，等后续任务落地 client-side
// 工具执行后再补。
(() => {
  "use strict";

  const els = {
    status: document.getElementById("status"),
    errorBar: document.getElementById("error-bar"),
    messages: document.getElementById("messages"),
    composer: document.getElementById("composer"),
    input: document.getElementById("input"),
    sendBtn: document.getElementById("send-btn"),
  };

  let ws = null;
  let sessionId = null;
  /** @type {HTMLElement|null} 当前正在流式追加的 agent 消息气泡 */
  let pendingAgentBubble = null;
  let pendingAgentText = "";

  function setStatus(state, label) {
    els.status.textContent = label;
    els.status.className = `status status--${state}`;
  }

  function showError(message) {
    els.errorBar.textContent = message;
    els.errorBar.hidden = false;
  }

  function clearError() {
    els.errorBar.hidden = true;
    els.errorBar.textContent = "";
  }

  function scrollToBottom() {
    els.messages.scrollTop = els.messages.scrollHeight;
  }

  function appendMessage(role, text) {
    const bubble = document.createElement("div");
    bubble.className = `msg msg--${role}`;
    bubble.textContent = text;
    els.messages.appendChild(bubble);
    scrollToBottom();
    return bubble;
  }

  function appendToolCallNote(text, isError) {
    const note = document.createElement("div");
    note.className = "tool-call" + (isError ? " tool-call--error" : "");
    note.textContent = text;
    els.messages.appendChild(note);
    scrollToBottom();
    return note;
  }

  function beginAgentBubble() {
    pendingAgentText = "";
    pendingAgentBubble = document.createElement("div");
    pendingAgentBubble.className = "msg msg--agent msg--pending";
    els.messages.appendChild(pendingAgentBubble);
    scrollToBottom();
  }

  function appendAgentDelta(delta) {
    if (!pendingAgentBubble) {
      beginAgentBubble();
    }
    pendingAgentText += delta;
    pendingAgentBubble.textContent = pendingAgentText;
    scrollToBottom();
  }

  function finishAgentBubble(finalContent) {
    if (!pendingAgentBubble) {
      // 没有流式 delta 就直接给了 turn_end（比如工具调用后的最终答案），
      // 仍要展示出来，不能因为没有 pending 气泡就丢掉这条回复。
      if (finalContent) {
        appendMessage("agent", finalContent);
      }
      return;
    }
    if (finalContent) {
      pendingAgentText = finalContent;
    }
    pendingAgentBubble.textContent = pendingAgentText;
    pendingAgentBubble.classList.remove("msg--pending");
    pendingAgentBubble = null;
    pendingAgentText = "";
  }

  function setComposerEnabled(enabled) {
    els.input.disabled = !enabled;
    els.sendBtn.disabled = !enabled;
  }

  async function createSession() {
    const res = await fetch("/api/sessions", { method: "POST" });
    if (!res.ok) {
      throw new Error(`创建会话失败: HTTP ${res.status}`);
    }
    const body = await res.json();
    if (!body.session_id) {
      throw new Error("创建会话失败: 响应缺少 session_id");
    }
    return body.session_id;
  }

  function wsURL(id) {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    return `${proto}//${location.host}/api/sessions/${id}/stream`;
  }

  function connect(id) {
    setStatus("connecting", "connecting…");
    const socket = new WebSocket(wsURL(id));

    socket.addEventListener("open", () => {
      setStatus("open", "已连接");
      clearError();
      setComposerEnabled(true);
    });

    socket.addEventListener("message", (event) => {
      let frame;
      try {
        frame = JSON.parse(event.data);
      } catch (err) {
        showError("收到无法解析的服务端消息");
        return;
      }
      handleServerFrame(frame);
    });

    socket.addEventListener("close", (event) => {
      setStatus("closed", "连接已断开");
      setComposerEnabled(false);
      showError(
        event.reason
          ? `连接已断开：${event.reason}`
          : "连接已断开，无法继续对话（刷新页面重试）"
      );
    });

    socket.addEventListener("error", () => {
      setStatus("closed", "连接异常");
      showError("WebSocket 连接异常，请检查 gateway 是否运行");
    });

    return socket;
  }

  function handleServerFrame(frame) {
    switch (frame.type) {
      case "text_delta":
        appendAgentDelta(frame.delta ?? "");
        break;

      case "tool_call_start":
        appendToolCallNote(`🔧 调用工具 ${frame.name ?? frame.tool_call_id} …`);
        break;

      case "tool_call_end":
        appendToolCallNote(
          `${frame.is_error ? "⚠️" : "✅"} 工具 ${frame.name ?? frame.tool_call_id} ${
            frame.is_error ? "失败" : "完成"
          }${frame.result ? `: ${frame.result}` : ""}`,
          Boolean(frame.is_error)
        );
        break;

      case "tool_call": {
        // server-side loop 请求了一个 client-side 工具，但本前端还不执行
        // 任何 client-side 工具（tool_result 帧服务端也还没接），只做可见
        // 提示，不假装已经处理。
        const name = frame.function?.name ?? frame.name ?? "unknown";
        appendToolCallNote(`🔧 agent 请求 client 工具 ${name}（当前前端未实现执行）`);
        break;
      }

      case "turn_end":
        finishAgentBubble(frame.final_content ?? "");
        setComposerEnabled(true);
        break;

      case "error":
        finishAgentBubble("");
        showError(`agent 错误${frame.code ? ` (${frame.code})` : ""}: ${frame.message ?? "未知错误"}`);
        setComposerEnabled(true);
        break;

      case "cancelled":
        finishAgentBubble("");
        appendMessage("system", "已取消当前回复");
        setComposerEnabled(true);
        break;

      default:
        console.warn("anymate: unknown frame type", frame.type, frame);
    }
  }

  function sendUserMessage(content) {
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      showError("尚未连接到 gateway，无法发送消息");
      return;
    }
    ws.send(JSON.stringify({ type: "user_message", content }));
    beginAgentBubble();
    setComposerEnabled(false);
  }

  function autoResize() {
    els.input.style.height = "auto";
    els.input.style.height = `${Math.min(els.input.scrollHeight, 160)}px`;
  }

  els.input.addEventListener("input", autoResize);

  els.input.addEventListener("keydown", (event) => {
    if (event.key === "Enter" && !event.shiftKey) {
      event.preventDefault();
      els.composer.requestSubmit();
    }
  });

  els.composer.addEventListener("submit", (event) => {
    event.preventDefault();
    const text = els.input.value.trim();
    if (!text) return;
    appendMessage("user", text);
    sendUserMessage(text);
    els.input.value = "";
    autoResize();
  });

  async function init() {
    setComposerEnabled(false);
    try {
      sessionId = await createSession();
      ws = connect(sessionId);
    } catch (err) {
      setStatus("closed", "连接失败");
      showError(err instanceof Error ? err.message : String(err));
    }
  }

  init();
})();
