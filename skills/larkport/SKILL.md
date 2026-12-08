---
name: larkport
description: >-
  通过本地 larkport CLI 读写个人飞书 / Lark 消息、查询会话与历史、下载附件，或编写、回放验证并运行基于 larkport watch 的本地消息监听与唤醒脚本。凡涉及操作飞书账号、监听飞书群/私聊事件或按需唤醒 Agent 时激活。
---

# LarkPort 操作与监听指南

通过本地 `larkport` CLI 与远端 `larkport serve` 通信，实现飞书 / Lark 的双向消息收发与事件监听。服务端采用单密钥 Bearer 鉴权（`LARKPORT_TOKEN`），所有本地交互仅通过 `larkport` CLI 完成。

## 1. 调用硬约束

- **统一附加 `--json`**：全部查询与操作命令必须带 `--json`，只解析 `stdout` 的 JSON/NDJSON；日志与诊断信息在 `stderr`。
- **按退出码判定结果**：
  - `0`：成功。
  - `2`：参数或本地配置错误（检查 `larkport config` 与命令行参数）。
  - `3`：单密钥鉴权失败（检查 `LARKPORT_TOKEN` 或本地配置中的 `token`）。
  - `4`：飞书账号登录态失效，停止重试并提示用户执行 `larkport login` 重新扫码。
  - `5`：网络或远端服务端不可达。
  - `1`：其他业务或上游错误，读取 `stdout`/`stderr` 中的 `error.code` 与 `error.message`。
- **先查后发、避免重复**：上下文不明时先调用 `history`；不得对同一意图重复发送；未经明确授权不主动外发消息；注意 `react` 对他人消息会触发飞书已读状态。
- **多账号切换**：默认使用配置中的 `default_account`；操作指定账号时传 `--account <account_id>`（或设置 `LARKPORT_ACCOUNT`）。

## 2. 主动操作速查（Outbound CLI）

所有示例均默认启用 `--json`：

```bash
# 服务与账号巡检
larkport status --json
larkport accounts list --json

# 查会话、历史与搜索
larkport chats --query "研发" --json
larkport chats --refresh --json
larkport history <chat_id> --limit 20 --json
larkport history <chat_id> --limit 20 --before <position> --json
larkport search "关键词" --scope all --json          # scope: all | users | chats | messages

# 发消息（纯文本 / Markdown / @人 / 图片 / 文件）
larkport send --chat <chat_id> --text "已处理完成" --json
larkport send --chat <chat_id> --markdown "**定位完成**：已提交修复" --at "<user_id>:<显示名>" --json
larkport send --chat <chat_id> --image ./screenshot.png --json
larkport send --chat <chat_id> --file ./report.pdf --json
larkport send --chat <chat_id> --text "引用补充" --quote <msg_id> --json
larkport send --chat <chat_id> --text "话题内跟进" --root <root_msg_id> --json

# 快捷回复、表情、撤回与转发
larkport reply <msg_id> --text "收到，正在排查" --mode quote --json     # mode: quote | thread
larkport reply <msg_id> --markdown "详见下方结论" --mode thread --json
larkport react <msg_id> OK --json
larkport recall <msg_id> --json
larkport forward --to <target_chat_id> <msg_id_1> <msg_id_2> --json
larkport forward --to <target_chat_id> --merge <msg_id_1> <msg_id_2> --json

# 下载消息附件（media_key 来自事件或 history 的 content.attachments[]）
larkport download --chat <chat_id> --msg <msg_id> --key <media_key> -o ./attachment.bin --json
```

## 3. Event Envelope v1 关键字段

`watch --json` 与 `replay --json` 每行输出一条标准 JSON 事件：

| 字段路径 | 类型 | 用途 |
| :--- | :--- | :--- |
| `seq_id` | `int` | 全局单调递增序号，驱动游标续传 |
| `event_type` | `str` | `message.received` / `message.recalled` / `account.status_changed` / `heartbeat` |
| `account_id` | `str` | 账号别名 |
| `delivery_mode` | `str` | `realtime`（实时） / `backfill`（断线缺口补拉） / `system` |
| `data.msg_id` | `str` | 飞书消息 ID（用于 `reply` / `react` / `download`） |
| `data.created_at` | `str` | 飞书原始 ISO-8601 时间戳 |
| `data.chat.chat_id` / `.name` / `.chat_type` | `str` | 会话 ID、群名、类型（`p2p` / `group` / `topic_group`） |
| `data.sender.user_id` / `.name` / `.is_self` | `str`/`bool` | 发送者信息与是否本账号本人手动发送 |
| `data.flags.at_me` | `bool` | 是否 `@` 了当前账号 |
| `data.flags.sent_by_larkport` | `bool` | 是否经由 LarkPort 发出（**防回环核心判定字段**） |
| `data.thread.scope` / `.reply_anchor` | `str`/`null` | `chat` 或 `topic` 及话题根锚点 |
| `data.content.title` / `.text` | `str` | 标题与纯文本摘要（内嵌媒体标注 `[图片 #1]`） |
| `data.content.attachments[]` | `list` | 附件数组（含 `index` / `kind` / `media_key` / `filename` / `mime`） |

## 4. 编写、验证与运行本地监听脚本

用户要求“监听某个群 / 某类消息并在命中时唤醒 Agent”时，严格按以下步骤执行：

1. **禁止手写传输层**：不直接连 WebSocket/SSE，不解析 Protobuf。正式模式一律通过子进程启动：
   ```bash
   larkport watch --cursor-file ~/.larkport/<name>.seq --json
   ```
   断线重连、心跳重建与游标原子更新均由 `larkport watch` 内部透明处理。
2. **优先基于参考模板定制**：复用并按需裁剪 `skills/larkport/examples/antigravity_watcher.py`（Antigravity 双模式）或 `skills/larkport/examples/generic_watcher.py`（Claude Code / Codex / 自定义命令）。
3. **上线前必做回放干跑验证（`--dry-run`）**：脚本必须支持 `--dry-run`（从 `stdin` 读取 NDJSON，按事件时间戳模拟防抖，仅打印命中批次与唤醒负载，不实际唤醒）：
   ```bash
   larkport replay --last 100 --json | python watcher.py --chat <chat_id> --dry-run
   # 若需缩小到单个会话：
   larkport replay --last 100 --chat <chat_id> --json | python watcher.py --chat <chat_id> --dry-run
   ```
4. **验证命中率与防抖批次无误后再启动常驻监听**：
   ```bash
   python watcher.py --chat <chat_id> --cursor-file ~/.larkport/watcher.seq
   ```

## 5. 监听脚本强制守卫规则

任何监听脚本必须同时落实以下五项硬约束：

1. **强制防自回环**：遇到 `data.flags.sent_by_larkport == true` 的事件必须无条件丢弃，严禁触发唤醒。
2. **显式处理 `delivery_mode == "backfill"`**：禁止把缺口补拉事件与实时事件混为一谈。默认按 `data.created_at` 过滤过期补拉（如超过 600 秒仅写日志不唤醒）或直接丢弃全部 `backfill`，仅在用户明确要求补处理离线消息时放行。
3. **会话白名单**：必须限定目标 `chat_id` 白名单（可叠加 `at_me`、关键词/正则、忽略短句等条件），禁止无条件监听并唤醒整个账号的全部群聊。
4. **同会话防抖聚合（Debounce）**：对同一 `chat_id` 短时间内的连发消息按窗口（默认 3 秒，设置最大等待上限如 15 秒）合并为单批次再唤醒一次；若收到 `message.recalled`，从待发缓冲中剔除对应 `msg_id`。
5. **自主回复决策边界**：唤醒 Prompt 必须注入触发消息 JSON 与按需拉取的近期 `larkport history` 摘要，并明确告知被唤醒的 Agent：
   > “你由飞书新消息唤醒，请结合上下文自主判断是否需要行动；无需回复时直接静默结束，需要回复时自行调用 `larkport reply` 或 `larkport send`。”
   切勿把监听脚本写成机械自动回复器。

补充事件处理：收到 `event_type == "account.status_changed"` 且 `data.status == "auth_required"` 时，记录明确告警提醒用户执行 `larkport login`，不唤醒 Agent。

## 6. Antigravity 双唤醒模式与通用宿主

### 模式 A：Antigravity 桌面可见会话（推荐交互与可接管场景）

调用本地 `ConversationService/CreateConversation`（Connect HTTP+JSON），在 Antigravity 桌面端新建可见会话并立即注入唤醒 Prompt，用户可随时查看进度或人工接管：

- **端点**：`POST http://$ANTIGRAVITY_LS_ADDRESS/product.v1.ConversationService/CreateConversation`
- **必填请求头**：
  - `Content-Type: application/json`
  - `Connect-Protocol-Version: 1`
  - `x-antigravity-csrf-token: $ANTIGRAVITY_CSRF_TOKEN`
- **请求体**：
  ```json
  {
    "title": "飞书消息 · 订单研发群 (2条)",
    "tags": ["larkport", "chat:7123456789012345678"],
    "projectId": "<可选，取自 ANTIGRAVITY_PROJECT_ID>",
    "prompt": [{ "text": "<结构化唤醒 Prompt>" }]
  }
  ```
- 参考实现：`skills/larkport/examples/antigravity_watcher.py --mode desktop`。

### 模式 B：无头 CLI 模式（后台静默执行 / 多 Agent 宿主）

通过子进程无头唤起本地 Agent CLI，将唤醒 Prompt 作为参数或通过 `stdin` 传入：

- **Antigravity CLI**：`skills/larkport/examples/antigravity_watcher.py --mode cli --cli-cmd "agy -p {prompt}"`（若目标 CLI 从标准输入读入，省略 `{prompt}` 即可自动经 `stdin` 传递）。
- **Claude Code / Codex / 自定义命令**：`skills/larkport/examples/generic_watcher.py`：
  - `--agent claude` → `claude -p <prompt>`
  - `--agent codex` → `codex exec <prompt>`
  - `--agent custom --cmd "<command template>"` → 任意自定义脚本或 Agent 入口。
