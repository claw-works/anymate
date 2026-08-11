# anymate

> Anymate. More than animate.

多端统一 agent server：一个 server-side agent loop，驱动 web / desktop / CLI /
mobile / MCU 等各种"手脚"客户端。执行引擎（pi、Claude Code 等 CLI agent）可插拔，
记忆/知识/技能后端由 [agentmate](https://github.com/claw-works/agentmate) 提供
（共享服务，独立部署，不属于本项目）。

## 架构

```
Clients (Web / Desktop / CLI / Mobile / MCU-ESP32)
   │  单一 WS session 协议：
   │  - client→server: 连接时上报本地 tool schema；用户输入
   │  - server→client: 模型输出的 tool_call（client-side 工具）
   │  - client→server: tool_result
   │
┌──▼──────────────────────────────────────┐
│  anymate server (Go)                     │
│  - Session 管理 + WS gateway              │
│  - Agent loop：调 Engine 接口做推理+决策    │
│  - Tool dispatch:                         │
│      server-side 工具 → 直接执行            │
│      client-side 工具 → 序列化推给对应连接    │
└──────┬─────────────────────┬──────────────┘
       │ Engine (可插拔)       │ MCP/REST 调用
       │ 第一实现: pi           ▼
       │ 未来: Claude Code 等  agentmate (共享服务，独立部署)
       ▼                     memory/skills/knowledge/RAG
   本地/server-side 工具执行
```

## 核心设计决策

1. **Agent loop 永远跑在 server 端**，多端体验一致，模型上下文/记忆调用在云端闭环。
2. **执行引擎可插拔**：内部定义统一 `Engine` 接口（大致 `SendMessage` /
   `StreamEvents` / `Cancel`），pi 是第一个 adapter（走 pi 的 RPC mode，
   stdin/stdout JSONL 子进程通信），后续可以换/并存 Claude Code 等其他 CLI agent。
   **不要把 pi 的具体协议细节泄漏到 server 核心逻辑里。**
3. **工具执行位置动态路由，不套 MCP**：CLI/Desktop 本质是"server 模型的手"，不是
   独立的工具服务方。协议比 MCP 薄：client 连接时一次性上报本地 tool schema，
   server 端模型吐出的 tool_call 按工具注册的执行位置分流——
   server-side 直接执行，client-side 序列化推给对应 client 执行，
   client 把 tool_result 传回来拼进模型下一轮。
4. **MCU（如 ESP32）走同一套 WS 协议的子集**，不单开协议（不用 MQTT/CoAP）。
   MCU 不跑 agent loop，只注册离散动作类工具（如 `move_forward(meters)`、
   `shake_left()`）和简单交互（按键审批、语音）。协议统一，工具集不同。
5. **agentmate 是共享服务**，本项目只作为它的 REST/MCP 消费者，不修改 agentmate
   代码、不做特殊耦合。

## 目录结构（草案）

```
cmd/server/       # 入口
internal/engine/  # Engine 接口 + pi adapter（后续加其他 adapter）
internal/session/ # session 生命周期、多 client 管理
internal/gateway/ # WS/gRPC 接入层，多端协议适配
internal/tools/   # 工具注册表：server-side / client-side 分流逻辑
docs/             # 设计文档
```

## 已实现

- **OpenAI Chat Completions 兼容层**（`/api/openai/chat/completions`）：走 pi engine，
  支持流式/非流式响应和 `tool_calls`。已知限制：pi CLI 目前无法"声明工具但
  不执行"，client 自定义 tools 暂时无法透传，计划在后续版本解决。
- **Gateway session 生命周期加固**：空闲 30 分钟自动回收（`DELETE
  /api/sessions/{id}` 可显式提前销毁）；同一 session 拒绝并发第二条 WS
  连接（断线重连仍然允许）；`/api/` 路由支持可选 Bearer token 认证
  （`ANYMATE_API_TOKEN`，未设置时不启用）；进程收到 SIGINT/SIGTERM 走
  graceful shutdown。

## 已知限制

- pi 引擎当前只把最后一条 user 消息传给 `pi --no-session`，`agentloop.Loop`
  维护的多轮历史（含工具调用结果）对 pi 不可见，每次是"失忆"的单轮对话。
- client 自定义工具声明（`register_tools` 帧）不会传给 pi 引擎，client-side
  工具分发链路尚未打通（`tool_result` 帧目前直接返回 error）。

## 状态

项目骨架 + 首个功能落地阶段。核心架构（Engine 接口、多端 WS 协议、
agentmate 集成方式）已确立，持续实现中。
