# LarkPort 架构与接口设计文档

> **文档状态**：草案 v1.0  
> **目标定位**：面向通用 Agent 的个人飞书 / Lark 双向协议端口（Bidirectional IM Port）  
> **技术栈**：Rust（Edition 2024）单二进制 C/S + Docker 部署 + 本地 CLI + Agent Skill + TypeScript 协议抽取工具链

---

## 1. 产品定位与设计原则

### 1.1 核心定位

`LarkPort` 是一个基于纯飞书 / Lark Web 私有协议的开源双向通信网关，面向各类通用 AI Agent（Antigravity、Claude Code、Codex、OpenClaw 及自研框架），将个人飞书账号封装为稳定、可控、零官方审批门槛的标准化 I/O 端口：

- **零开放平台依赖**：不注册开发者应用，不依赖管理员权限审批，不受官方应用权限隔离、外部群禁拉 Bot、Bot 不可互相 `@` 及月调用配额限制。扫码登录个人账号后，该账号在飞书 Web 端具备的会话视野与操作能力均可通过标准接口暴露给下游 Agent。
- **远端常驻 + 本地轻量（C/S 分离）**：服务端以 Docker 容器常驻远端（或内网主机 / NAS），7×24 小时维持长连接与消息持久化；本地工作机仅部署轻量 `larkport` CLI（配置服务端地址、端口与密钥）并挂载配套 `SKILL.md`。
- **协议收敛与决策外置（Code-as-Rules）**：`LarkPort` 不内置僵化的可视化规则表单，也不捆绑特定 Agent 的自动回复管道。服务端与 CLI 专注于把底层私有二进制协议转化为干净、有序、可断点续传的事件流与主动操作原语；消息过滤、防抖聚合、零 Token 机械处理及如何唤醒目标 Agent，均由用户指挥 Agent 编写轻量监听脚本自由控制。Agent 被唤醒后自主决定下一步动作（静默处理、查资料、执行本地任务、跨群通知或调用工具回复）。

### 1.2 工程边界与核心约定

1. **单二进制双模式与极简本地界面**：同一个 Rust 编译产物 `larkport` 同时承担服务端（`larkport serve`，运行于 Docker）与本地薄客户端（`larkport <command>`），共享核心 DTO 与事件 Schema，消除前后端协议漂移；本地面向 Agent 的交互面严格收敛为薄 CLI（`larkport`）与技能手册（`SKILL.md`），不引入额外协议适配层。
2. **独立自研与可维护性**：全部协议层与业务代码独立实现，采用宽松开源协议（MIT / Apache-2.0）。上游 Web 协议字段与命令映射通过独立 TypeScript 抽取流水线自动生成二进制描述符（`FileDescriptorSet`）与路由表，降低飞书发版带来的维护成本。
3. **基础设施与业务逻辑严格分层**：
   - `LarkPort` 承担全部底层协议与可靠性保障：扫码登录、双区隔离、WS 心跳与 ACK、断线重连、`position` 缺口补拉、富文本/多图/卡片归一化、防回环指纹标记、媒体分块传输、限流退避。
   - 监听脚本聚焦业务逻辑：按行消费 CLI 吐出的标准 NDJSON 事件，免写重连代码、免碰 Protobuf。

---

## 2. 总体系统架构

```mermaid
flowchart LR
    subgraph Upstream["飞书 / Lark Web 上游"]
        WS["Frontier WebSocket (wss)"]
        GW["IM Gateway RPC (/im/gateway/)"]
        FS["File Service (上传 / 下载)"]
    end

    subgraph RemoteDocker["远端 Docker 容器 (larkport serve)"]
        PROTO["协议编解码层 (prost + prost-reflect)"]
        FEISHU["飞书传输与会话池 (多账号 / 限流 / 缺口补拉)"]
        STORE["SQLite WAL (全局 seq_id / 消息 / 指纹 / 缓存)"]
        API["Axum HTTP + SSE 服务 (Bearer Token 鉴权)"]
        FEISHU <--> PROTO
        FEISHU --> STORE
        STORE --> API
        API --> FEISHU
    end

    subgraph LocalHost["本地工作机 (零协议依赖)"]
        CLI_W["larkport watch (自动重连 + 游标续传)"]
        SCRIPT["Agent 编写的本地监听脚本 (过滤 / 防抖 / 机械处理)"]
        AGENT["通用 Agent (Antigravity / Claude Code / Codex)"]
        CLI_ACT["larkport CLI + SKILL.md (send / reply / history / download)"]
        CLI_W -->|"NDJSON stdout"| SCRIPT
        SCRIPT -->|"按需唤醒 (注入上下文)"| AGENT
        AGENT -->|"自主决策后调用"| CLI_ACT
    end

    WS <--> FEISHU
    GW <--> FEISHU
    FS <--> FEISHU
    API -->|"SSE 事件流 (since_seq)"| CLI_W
    CLI_ACT -->|"HTTPS REST / 流式媒体"| API
```

### 2.1 数据流向闭环

1. **入站事件流（Inbound）**：远端容器持续接收飞书长连接推送（及缺口补拉）→ 解码归一化 → 写入 SQLite 并分配全局单调递增 `seq_id` → 通过 SSE 实时广播给已认证客户端。本地 `larkport watch` 维护自动重连与游标文件，将事件逐行以 NDJSON 输出给监听脚本。
2. **按需唤醒（Wakeup）**：本地监听脚本过滤无关群聊、忽略 `sent_by_larkport = true` 的回声、合并连续消息、处理无需大模型的机械归档；仅对命中条件的事件拼装上下文并唤醒本地通用 Agent。
3. **主动操作（Outbound）**：Agent 醒来后（或平时主动工作时），依据 `SKILL.md` 调用本地 `larkport` CLI（查询历史、下载附件、发送文本/Markdown/文件、回复话题、添加表情等），CLI 携带密钥向远端容器发起请求，由容器记录防回环指纹并调用飞书网关完成投递。

---

## 3. Cargo Workspace 目录与技术栈规划

### 3.1 技术栈基线

| 领域 | 选型与基线版本 | 说明 |
| :--- | :--- | :--- |
| **核心语言** | Rust `edition = "2024"`（`stable`） | 善用原生 `async fn` trait、`std::sync::LazyLock`、`let` 链；单二进制交付、低内存占用 |
| **异步运行时** | `tokio` `1.54+` | 全栈真异步，多账号长连接并发与优雅退出 |
| **Web / SSE 服务端** | `axum` `0.8` + `tower-http` | 轻量、与 `tokio`/`hyper` 原生契合，原生支持 SSE 流式响应与 multipart 上传 |
| **Protobuf 引擎** | `prost` `0.14` + `prost-reflect` `0.16` + `protox` | 纯 Rust 编译核心 `.proto`（无需系统安装 `protoc`）；高频核心帧静态编译，长尾网关 RPC 通过 `FileDescriptorSet` 动态反射与 JSON 互转 |
| **HTTP / WS 客户端** | `reqwest`（薄 CLI）+ 可插拔 `Transport`（服务端默认标准 TLS，可选 `wreq` `0.16` BoringSSL 指纹）+ `tokio-tungstenite` `0.30` | CLI 保持零 C 依赖极简交叉编译；服务端支持按需切换浏览器级 TLS/HTTP2 指纹与出口代理 |
| **嵌入式存储** | `rusqlite` `0.43`（bundled SQLite + WAL） | 零外部数据库部署负担，单文件卷持久化；写路径串行化，读路径并发无阻塞 |
| **命令行与二维码** | `clap` `4.6` + `qrcode` | 标准子命令体系与本地终端 UTF-8 半块字符二维码渲染 |
| **加密与校验** | `chacha20poly1305` / `aes-gcm` + `crc32fast` + `md-5` + `flate2` | 凭证落盘加密、媒体分块 CRC32、Frontier `access_key` 计算、WS 帧 Gzip 解压 |
| **协议抽取工具链** | TypeScript（Node 26 LTS + pnpm 12，全量 ESM） | 仅用于开发期/维护期从飞书 Web 公开前端资产提取最新 `.proto` / `descriptor.bin` / `cmd_map.json` |

> **研发构建优化**：Workspace 根 `Cargo.toml` 应为 `rusqlite`、`prost`、`flate2`、加密及压缩依赖配置 `[profile.dev.package.*] opt-level = 3`，保证日常全量单元测试在秒级完成。

### 3.2 目录结构与 Crate 职责

```text
LarkPort/
├── Cargo.toml                      # Workspace 根配置与统一依赖版本管理
├── Dockerfile                      # 多阶段构建极简服务端镜像
├── docker-compose.yml              # 远端一键部署模板
├── docs/
│   └── architecture.md             # 本架构与接口设计文档
├── proto/
│   ├── core/                       # 手工精简维护的高频核心 .proto（Frame / Packet / 基础消息实体）
│   └── generated/                  # 由 tools/proto-extractor 生成的 descriptor.bin 与 cmd_map.json
├── skills/
│   └── larkport/
│       ├── SKILL.md                # 通用 Agent 技能手册（主动操作 + 监听脚本编写指南）
│       └── examples/               # 监听脚本参考模板（Antigravity / Claude Code / 通用）
├── tools/
│   └── proto-extractor/            # 独立 TypeScript 协议与命令表抽取工具
└── crates/
    ├── larkport-types/             # 共享领域模型、EventEnvelope、RichText AST、API DTO、错误码
    ├── larkport-proto/             # 静态 prost 类型 + prost-reflect 动态池 + 消息编解码归一化
    ├── larkport-feishu/            # 飞书/Lark Web 私有协议客户端（扫码/保活/WS/网关RPC/媒体/限流）
    ├── larkport-core/              # 多账号管理器、SQLite 存储、seq_id 分配、缺口补拉引擎、广播总线
    ├── larkport-server/            # Axum HTTP + SSE 服务端、Bearer 鉴权、远程扫码会话、媒体代理
    └── larkport-cli/               # 统一二进制入口（larkport serve + 全部客户端子命令）
```

各 crate 依赖方向严格单向无环：

```text
larkport-types
  ▲
  ├── larkport-proto
  │     ▲
  │     └── larkport-feishu
  │           ▲
  │           └── larkport-core
  │                 ▲
  │                 └── larkport-server
  │                       ▲
  └───────────────────────┴── larkport-cli (聚合 serve 与薄客户端命令)
```

---

## 4. 飞书 Web 底层协议边界与可靠性设计

### 4.1 双区域同构配置

国内版（`feishu`）与国际版（`lark`）共用同一套 Web 协议与 Protobuf 结构，差异仅在于域名、`web_app_id` 与默认语言。每个账号在创建/登录时绑定固定区域，凭证与 Cookie 严格隔离，禁止跨区混用。

| 字段 | 国内版 (`feishu`) | 国际版 (`lark`) |
| :--- | :--- | :--- |
| 根域名 | `feishu.cn` | `larksuite.com` |
| Web 入口域 | `https://www.feishu.cn` | `https://www.larksuite.com` |
| 账号域 | `https://accounts.feishu.cn` | `https://accounts.larksuite.com` |
| Ticket 域 | `https://login.feishu.cn/suite/passport/frontier_ticket/` | `https://login.larksuite.com/suite/passport/frontier_ticket/` |
| 内部网关域 | `https://internal-api-lark-api.feishu.cn` | `https://internal-api-lark-api.larksuite.com` |
| 文件服务域 | `https://internal-api-lark-file.feishu.cn` | `https://internal-api-lark-file.larksuite.com` |
| 长连接地址 | `wss://msg-frontier.feishu.cn/ws/v2` | `wss://msg-frontier.larksuite.com/ws/v2` |
| 默认语言 | `zh_CN` | `en_US` |

### 4.2 认证、凭证加密与连接状态机

- **纯 HTTP 远程扫码闭环**：
  1. `POST {accounts_origin}/accounts/qrlogin/init` 拿到 `x-flow-key` 与 `step_info.token`，拼装二维码负载 `{"qrlogin":{"token":"<token>"}}` 返回给本地 CLI 在终端渲染。
  2. 服务端后台以 2 秒间隔轮询 `POST {accounts_origin}/accounts/qrlogin/polling`，向外推送状态变更（`waiting` → `scanned` → `confirmed` / `expired` / `canceled`）。
  3. 确认后提取 `session`、`passport_web_did`、`swp_csrf_token` 等 Cookie，拉取用户信息（`user_id`）及 Web 端元数据（`app_key`、`teaAppId`），完成初始化。
- **紧急兜底**：支持通过 API/CLI 导入浏览器完整 Cookie 字符串，应对强企业第三方 SSO 或硬件密钥登录场景。
- **凭证落盘安全**：远端 `/data/accounts/<account_id>/credentials.enc` 使用服务端配置的加密密钥（或自动生成的本地主密钥）经 AEAD 加密落盘，避免容器卷泄露明文 Cookie。
- **状态机与探针隔离**：
  - 状态：`Idle` → `Connecting` → `Running` ↔ `Reconnecting`；异常终态：`AuthRequired` / `Stopped`。
  - 重连前通过 `frontier_ticket` 探针严格区分**瞬时网络故障**（指数退避重连，上限 60s）与**服务端明确注销会话**（切入 `AuthRequired`，发出 `account.status_changed` 事件通知下游人工重扫，停止无效重试）。

### 4.3 三通道事件采集与缺口补拉

飞书 Web 长连接并非所有消息都在单一推送帧里完整下发，`larkport-feishu` 与 `larkport-core` 协作实现双轨零漏收：

1. **Frontier WebSocket 实时主通道**：
   - 握手按 `MD5("2" + app_key + device_id + salt)` 生成 `access_key`，优先使用实时 `ticket` 返回的 `device_id` 建连，声明 `accept_encoding=gzip`，并对历史凭证中的旧版占位 `app_key` 自动自愈刷新。
   - 定时心跳（优先遵循握手响应 `Handshake-Options: ping-interval` 协商值，默认 25s 发送 `cmd=4`，并配无流量超时看门狗与 `4301`/`4302` 异常关帧 ticket 重探），对所有带 `sid` 的下行帧立即回复 `cmd=1` ACK（防止服务端重推风暴）。
   - 全量处理三类推送帧：
     - **常规推送 (`cmd=6`)**：直接解码 `PushMessagesRequest` 中的消息列表与 `messagesAtMe` 标记；
     - **SID 延迟推送 (`cmd=6000`)**：常见于卡片与复杂消息，提取 `sid` 及 `compactedSids` 后立即调网关 `PullPacketsBySidsRequest`（`cmd=12001`）补拉完整内容；
     - **逐条转发推送 (`cmd=134`)**：推送仅含全量 `messageIds` 与最后一条正文，缺失 ID 自动调 `PullMessagesByIdsRequest`（`cmd=8`）补齐并按 `position` 排序入库。
2. **只读缺口补拉副通道（Backfill Engine）**：
   - 触发时机：WS 每次重连成功后立即执行一次 + 运行期间低频巡检（默认 120s，可配置）。
   - 执行逻辑：调用 `PullFeedCardsRequest`（`cmd=1000`）只读翻阅最近有更新的收件箱卡片（含折叠盒子自动展开，不触发已读状态变更）→ 批量查 `PullChatsByIdsRequest`（`cmd=64`）获取服务端 `lastMessagePosition` → 与本地 SQLite 中该会话已存最大 `position` 比对 → 首次发现的陈旧历史会话直接登记水位避免历史泛洪，近期活跃缺口则调用 `PullMessagesByPositionsRequest`（`cmd=43`）补拉。
   - **区分实时与补拉**：补拉入库的消息写入事件流时标注 `delivery_mode = "backfill"`，并保留真实 `created_at`，监听脚本可按需选择忽略过期补拉或仅做静默入档。

### 4.4 已知协议陷阱的统一兜底

| 协议陷阱 | LarkPort 统一处理方案 |
| :--- | :--- |
| **多图富文本漏图** | 递归遍历 `RichText` 元素树（兼容扁平与块级树形结构），将所有内嵌图片、视频、文件、表情统一抽入顶层 `attachments[]` 数组，同时在纯文本摘要中保留 `[图片 #1]` 对应索引。 |
| **话题群 vs 普通群回复锚点不同** | 本地缓存各会话的 `chat_mode`；归一化计算 `scope` (`"chat"` \| `"topic"`) 与 `reply_anchor`（话题根 ID）。发送回复时由服务端自动识别会话模式并构造正确的 `rootId` / `parentId`。 |
| **消息体 `sender_type` 不可靠** | 机器人私聊常被标记为普通用户；通过 `PullChattersByIdsRequest` 按需查询并缓存发送人真实角色（`user` / `bot` / `ai`）。 |
| **自发消息回声死循环** | 所有经 LarkPort 主动发出的消息，发送前登记 `cid`，发送成功后登记 `msg_id` 至 `outbound_fingerprints` 表；WS 回声抵达时精确匹配并置 `sent_by_larkport = true`。 |
| **单账号并发连接冲突** | 服务端内部按 `(region, user_id)` 持有唯一连接锁，禁止同一飞书用户在多个账号别名下重复建连；同时内置令牌桶限流（单账号默认发送速率上限与随机抖动）降低触发风控概率。 |

---

## 5. 本地存储模型与事件序设计（SQLite WAL）

远端容器挂载 `/data/larkport.db`，开启 `PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;`。

### 5.1 核心表结构

```sql
-- 1. 账号表
CREATE TABLE accounts (
    account_id      TEXT PRIMARY KEY,          -- 用户自定义别名，如 "work" / "default"
    region          TEXT NOT NULL,             -- "feishu" | "lark"
    user_id         TEXT,                      -- 飞书内部 user_id
    user_name       TEXT,
    status          TEXT NOT NULL,             -- idle | connecting | running | reconnecting | auth_required | stopped
    last_error      TEXT,
    updated_at      INTEGER NOT NULL
);

-- 归档所属身份随清库释放。旧版已移除账号的归档保留匿名占位。
CREATE TABLE account_owners (
    account_id TEXT PRIMARY KEY,
    region TEXT,
    user_id TEXT
);

-- 2. 会话元数据与缺口游标表
CREATE TABLE chats (
    account_id      TEXT NOT NULL,
    chat_id         TEXT NOT NULL,
    chat_type       TEXT NOT NULL,             -- p2p | group | topic_group | unknown
    is_thread_chat  INTEGER NOT NULL DEFAULT 0,
    is_self_chat    INTEGER NOT NULL DEFAULT 0,
    name            TEXT,
    last_position   INTEGER NOT NULL DEFAULT 0,-- 本地已连续入库的最大 position
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (account_id, chat_id)
);

-- 3. 联系人 / 机器人缓存表
CREATE TABLE chatters (
    account_id      TEXT NOT NULL,
    chatter_id      TEXT NOT NULL,
    name            TEXT,
    chatter_type    TEXT NOT NULL,             -- user | bot | ai | unknown
    cached_at       INTEGER NOT NULL,
    PRIMARY KEY (account_id, chatter_id)
);

-- 4. 标准化消息归档表（按 (account_id, msg_id) 去重）
CREATE TABLE messages (
    account_id        TEXT NOT NULL,
    msg_id            TEXT NOT NULL,
    chat_id           TEXT NOT NULL,
    position          INTEGER,
    sender_id         TEXT NOT NULL,
    msg_type          TEXT NOT NULL,           -- text | post | image | file | media | audio | card | merge_forward | ...
    scope             TEXT NOT NULL,           -- chat | topic
    reply_anchor      TEXT,
    root_id           TEXT,
    parent_id         TEXT,
    at_me             INTEGER NOT NULL DEFAULT 0,
    is_self           INTEGER NOT NULL DEFAULT 0,
    sent_by_larkport  INTEGER NOT NULL DEFAULT 0,
    text_summary      TEXT NOT NULL,
    payload_json      TEXT NOT NULL,           -- 完整归一化消息体 JSON（含 attachments / mentions / card）
    created_at        INTEGER NOT NULL,        -- 飞书原始毫秒时间戳
    ingested_at       INTEGER NOT NULL,
    published         INTEGER NOT NULL DEFAULT 0, -- 首次投递后置 1，随消息保留
    PRIMARY KEY (account_id, msg_id)
);
CREATE INDEX idx_messages_chat_pos ON messages(account_id, chat_id, position DESC);
CREATE INDEX idx_messages_chat_time ON messages(account_id, chat_id, created_at DESC);

-- 5. 全局有序事件日志表（驱动 watch 断点续传与 replay 回放）
CREATE TABLE events (
    seq_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id        TEXT NOT NULL UNIQUE,      -- UUIDv7
    event_type      TEXT NOT NULL,             -- message.received | message.recalled | account.status_changed
    account_id      TEXT NOT NULL,
    chat_id         TEXT,
    msg_id          TEXT,
    delivery_mode   TEXT NOT NULL,             -- realtime | backfill | system
    envelope_json   TEXT NOT NULL,             -- 完整 EventEnvelope v1 JSON
    created_at      INTEGER NOT NULL
);
CREATE INDEX idx_events_account_seq ON events(account_id, seq_id);
CREATE INDEX idx_events_chat_seq ON events(chat_id, seq_id);

-- 6. 主动发送防回环指纹表（保留最近 24 小时自动清理）
CREATE TABLE outbound_fingerprints (
    account_id      TEXT NOT NULL,
    cid             TEXT NOT NULL,
    msg_id          TEXT,
    created_at      INTEGER NOT NULL,
    PRIMARY KEY (account_id, cid)
);
CREATE INDEX idx_outbound_msg_id ON outbound_fingerprints(account_id, msg_id);
```

### 5.2 无缝游标切换机制（不丢不重）

当客户端携带 `since_seq = N` 连接 SSE 事件流时，服务端按以下固定顺序执行，确保历史追赶与实时流切换期间零丢失、零重复：

1. **先订阅**内存中的实时广播通道 `broadcast::Receiver<Arc<EventEnvelope>>`；
2. **再查询** SQLite `SELECT * FROM events WHERE seq_id > N ORDER BY seq_id ASC` 分批推给客户端，记录已发送的最大序号 `last_sent_seq`；
3. **切换到**实时广播循环：对收到的每条事件检查 `event.seq_id <= last_sent_seq` 则丢弃，若发现 `event.seq_id > last_sent_seq + 1`（广播通道滞后 Lagged）则自动回查 SQLite 补齐区间后再继续实时推送。

---

## 6. 标准化事件契约（Event Envelope v1）

所有经由 SSE、CLI `watch --json`、`replay --json` 输出的事件均遵循同一版本化 JSON 结构。

### 6.1 通用外层结构

```json
{
  "schema_version": 1,
  "seq_id": 10482,
  "event_id": "019b1e3a-7c4d-7f20-a1b2-3c4d5e6f7081",
  "event_type": "message.received",
  "account_id": "work",
  "region": "feishu",
  "delivery_mode": "realtime",
  "emitted_at": "2026-12-09T02:50:12.345Z",
  "data": { ... }
}
```

### 6.2 `message.received` 完整负载示例

```json
{
  "schema_version": 1,
  "seq_id": 10482,
  "event_id": "019b1e3a-7c4d-7f20-a1b2-3c4d5e6f7081",
  "event_type": "message.received",
  "account_id": "work",
  "region": "feishu",
  "delivery_mode": "realtime",
  "emitted_at": "2026-12-09T02:50:12.345Z",
  "data": {
    "msg_id": "7446123456789012345",
    "position": 819,
    "created_at": "2026-12-09T02:50:11.902Z",
    "msg_type": "post",
    "chat": {
      "chat_id": "7123456789012345678",
      "chat_type": "group",
      "is_thread_chat": false,
      "is_self_chat": false,
      "name": "订单研发群"
    },
    "sender": {
      "user_id": "7011223344556677889",
      "name": "张三",
      "chatter_type": "user",
      "is_self": false
    },
    "flags": {
      "at_me": true,
      "sent_by_larkport": false
    },
    "thread": {
      "scope": "chat",
      "reply_anchor": null,
      "root_id": null,
      "parent_id": "7446123400000000001"
    },
    "content": {
      "title": "线上支付超时报错",
      "text": "@李四 帮看下这个报错截图 [图片 #1]，日志见附件 [文件 #2]",
      "mentions": [
        { "user_id": "7099887766554433221", "name": "李四", "is_me": true }
      ],
      "attachments": [
        {
          "index": 1,
          "kind": "image",
          "media_key": "img_v3_02a1_xxxx",
          "mime": "image/png",
          "width": 1920,
          "height": 1080,
          "size": null,
          "filename": null,
          "encrypted": false
        },
        {
          "index": 2,
          "kind": "file",
          "media_key": "file_v3_00b2_yyyy",
          "mime": "text/plain",
          "width": null,
          "height": null,
          "size": 48120,
          "filename": "order-error.log",
          "encrypted": false
        }
      ],
      "card": null,
      "merge_forward": null
    }
  }
}
```

### 6.3 其他事件类型

| `event_type` | `delivery_mode` | 核心 `data` 字段 | 典型用途 |
| :--- | :--- | :--- | :--- |
| `message.recalled` | `realtime` | `chat_id`, `msg_id`, `operator_id`, `recalled_at` | 监听脚本得知对方撤回消息，取消待发草稿 |
| `account.status_changed` | `system` | `previous_status`, `status`, `reason`, `action_required` | 账号凭证过期时发本地通知/提醒重新 `larkport login` |
| `heartbeat` | `system` | `server_time`, `latest_seq_id` | SSE 链路保活（默认仅 CLI 内部消费，不输出给脚本） |

---

## 7. 服务端 HTTP & SSE 接口契约（API v1）

### 7.1 公共约定

- **基础路径**：`/api/v1`（非 `/api/*` 路径默认由 `larkport-server` 直接提供内嵌的 Web 控制台静态资产与 SPA 回退）
- **鉴权方式**：所有除 `GET /api/v1/health` 与 `/api/v1/web/session` 外的 `/api/v1/*` 端点均支持两种等价鉴权方式：
  - **CLI / 自动化客户端**：携带单一 Bearer API 密钥请求头 `Authorization: Bearer <token>`；
  - **Web 控制台浏览器端**：通过 `POST /api/v1/web/session` 校验同一密钥换取无状态 HMAC-SHA256 签名的 `HttpOnly; SameSite=Strict` 会话 Cookie（Cookie 不含明文密钥，便于浏览器原生使用 SSE `EventSource` 与媒体内联预览）。
  *(禁止在 URL Query 中传递密钥，防止反代日志泄露。)*
- **幂等控制**：所有写接口支持可选 `Idempotency-Key: <uuid>` Header（服务端缓存 10 分钟），防止本地弱网重试导致消息重发。
- **统一错误响应**：
  ```json
  {
    "error": {
      "code": "ACCOUNT_AUTH_EXPIRED",
      "message": "账号 work 的飞书登录态已失效，请重新扫码登录",
      "retryable": false,
      "details": { "account_id": "work" }
    }
  }
  ```
  标准错误码：`UNAUTHORIZED`、`FORBIDDEN`、`INVALID_ARGUMENT`、`NOT_FOUND`、`ACCOUNT_NOT_FOUND`、`ACCOUNT_AUTH_EXPIRED`、`RATE_LIMITED`、`UPSTREAM_ERROR`、`INTERNAL_ERROR`。

### 7.2 端点清单

#### A. 系统健康与状态

| 方法与路径 | 鉴权 | 说明 |
| :--- | :--- | :--- |
| `GET /api/v1/health` | 无 | 存活探针（供 Docker `HEALTHCHECK` 与负载均衡调用），返回 `{"ok":true,"version":"..."}` |
| `GET /api/v1/web/session` | 无 | 查询当前浏览器 Web 会话状态，返回 `{"authenticated":bool,"version":"...","expires_at":...}` |
| `POST /api/v1/web/session` | 无 | 校验单密钥（`{"token":"..."}`）并签发无状态签名 `HttpOnly` 会话 Cookie |
| `DELETE /api/v1/web/session` | 无 | 登出并清除浏览器 Web 会话 Cookie |
| `GET /api/v1/status` | Bearer / Cookie | 返回服务版本、运行时长、最新 `seq_id`、各账号在线摘要 |

#### B. 账号管理与远程扫码登录

| 方法与路径 | 鉴权 | 说明 |
| :--- | :--- | :--- |
| `GET /api/v1/accounts` | Bearer | 列出所有已配置账号及其状态、区域、`user_id`、`user_name` |
| `POST /api/v1/accounts/{account_id}/qr-login/start` | Bearer | 发起扫码登录。Body: `{"region":"feishu"\|"lark"}`；返回 `{"session_id","qr_content","expires_in"}` |
| `GET /api/v1/accounts/{account_id}/qr-login/{session_id}` | Bearer | 轮询扫码结果（支持长轮询 `?wait_sec=20`）；返回 `status`: `waiting` \| `scanned` \| `confirmed` \| `expired` \| `canceled` 及完成后的账号摘要 |
| `POST /api/v1/accounts/{account_id}/cookie-import` | Bearer | 紧急 Cookie 导入兜底。Body: `{"region":"feishu","cookie":"..."}` |
| `POST /api/v1/accounts/{account_id}/reconnect` | Bearer | 手动触发指定账号重连并执行一次缺口补拉 |
| `DELETE /api/v1/accounts/{account_id}` | Bearer | 停止监听并清除该账号凭证（可选 `?purge_data=true` 同步清理消息库） |

#### C. 事件流与历史回放

| 方法与路径 | 鉴权 | 说明 |
| :--- | :--- | :--- |
| `GET /api/v1/events/stream` | Bearer | **SSE 实时事件流**（`Content-Type: text/event-stream`）。<br>Query：`account`（可选，不传则订阅全部账号）、`since_seq`（或 `Last-Event-ID` Header）、`from_now=true`（忽略历史只推连接后新事件）、`include_backfill=true\|false`（默认 `true`）。<br>每帧 `id: <seq_id>`、`event: <event_type>`、`data: <EventEnvelope JSON>`；每 15s 推送一次 `heartbeat` 帧。 |
| `GET /api/v1/events/replay` | Bearer | **历史事件回放**（供本地监听脚本干跑测试）。<br>Query：`account`、`chat_id`、`limit`（默认 50，最大 1000）、`since_seq`、`since_ts`、`until_ts`、`format=json\|ndjson`。 |

#### D. 会话、历史与搜索

| 方法与路径 | 鉴权 | 说明 |
| :--- | :--- | :--- |
| `GET /api/v1/chats` | Bearer | 查询已知/近期活跃会话列表。Query：`account`、`query`（名称模糊匹配）、`limit`、`refresh=true`（从飞书收件箱刷新最新列表） |
| `GET /api/v1/chats/{chat_id}` | Bearer | 获取单个会话详情（含 `chat_mode`、群名、本地最大 `position`） |
| `GET /api/v1/chats/{chat_id}/messages` | Bearer | 拉取会话历史。参数包括 `account`、`limit`（默认 20）、`before_position`、`source=auto\|local\|remote`。默认在线同步编辑和撤回，回源失败时使用已有归档。 |
| `GET /api/v1/search` | Bearer | 调用飞书内部搜索接口检索联系人、群组与消息。Query：`account`、`q`、`scope=all\|users\|chats\|messages` |
| `POST /api/v1/chats/p2p` | Bearer | 根据目标 `user_id` 创建或打开单聊并返回 `chat_id`。Body: `{"account_id","user_id"}` |

#### E. 消息主动操作

| 方法与路径 | 鉴权 | 说明 |
| :--- | :--- | :--- |
| `POST /api/v1/messages/send` | Bearer | 统一发送入口（详见下方 Body 契约），支持纯文本、Markdown 富文本、真 `@`、图片、文件、话题回复与引用回复 |
| `POST /api/v1/messages/{msg_id}/recall` | Bearer | 撤回自己发出的消息。Body: `{"account_id"}` |
| `POST /api/v1/messages/{msg_id}/reactions` | Bearer | 添加表情回应（注意：对他人消息点表情会触发飞书服务端标为已读）。Body: `{"account_id","reaction":"OK"}` |
| `DELETE /api/v1/messages/{msg_id}/reactions/{reaction}` | Bearer | 移除表情回应 |
| `POST /api/v1/messages/forward` | Bearer | 逐条或合并转发。Body: `{"account_id","msg_ids":[...],"to_chat_id":"...","merge":false}` |
| `POST /api/v1/chats/{chat_id}/read` | Bearer | 显式标记已读。Body: `{"account_id","max_position":819,"msg_ids":[...]}` |

`POST /api/v1/messages/send` 请求体示例：

```json
{
  "account_id": "work",
  "chat_id": "7123456789012345678",
  "content": {
    "kind": "markdown",
    "text": "@张三 定位完成，根因是连接池耗尽，已提交修复 PR。",
    "title": null,
    "mentions": [
      { "user_id": "7011223344556677889", "name": "张三" }
    ]
  },
  "reply": {
    "mode": "quote",
    "target_msg_id": "7446123456789012345"
  }
}
```

- `content.kind` 支持：`text` | `markdown` | `image`（传 `media_key`）| `file`（传 `media_key`, `filename`, `size`, `mime`）。
- `reply.mode` 支持：`thread`（回进话题，服务端自动适配普通群/话题群）| `quote`（主会话引用回复）；省略则为普通消息。
- 响应体：`{"msg_id":"7446123999999999999","cid":"...","sent_at":"..."}`。

#### F. 媒体中转代理

| 方法与路径 | 鉴权 | 说明 |
| :--- | :--- | :--- |
| `POST /api/v1/media/upload` | Bearer | `multipart/form-data` 流式上传本地图片或文件（字段 `account_id`, `kind=image\|file`, `file`）；服务端按飞书 `/uni_api/upload/{file,create,part,complete}`（4 MiB 阈值直传/分块与 `part_to_crc32` 校验）上传并返回 `{"media_key","filename","size","mime"}` |
| `GET /api/v1/media/download` | Bearer | 流式下载消息中的图片/附件（优先 `/download/messages/...`，400/404 自动回退 `/uni_api/download/file`）。Query：`account_id`、`chat_id`、`msg_id`、`media_key`；服务端支持可配置短期本地磁盘缓存（默认 LRU 512MB / 24h）减少重复向飞书拉取 |

#### G. 动态 RPC 逃生舱（高级扩展）

| 方法与路径 | 鉴权 | 说明 |
| :--- | :--- | :--- |
| `POST /api/v1/raw/rpc` | Bearer | 基于 `prost-reflect` 动态描述符直调任意 `/im/gateway/` 命令（如拉群成员、改群公告等尚未封装高层接口的功能）。Body: `{"account_id","command":"chats.PullChatChattersRequest","payload":{...}}` |

---

## 8. 本地薄 CLI 设计规范（`larkport`）

### 8.1 配置文件与环境变量

默认配置路径遵循平台标准（Linux/macOS：`~/.config/larkport/config.toml`；Windows：`%APPDATA%\larkport\config.toml`），支持多 Profile 切换，环境变量优先级高于配置文件：

```toml
default_profile = "prod"

[profiles.prod]
url = "https://lark.example.com"
token = "lp_xxxxxxxxxxxxxxxx"
default_account = "work"
timeout_sec = 30
```

环境变量：`LARKPORT_URL`、`LARKPORT_TOKEN`、`LARKPORT_ACCOUNT`、`LARKPORT_PROFILE`。

### 8.2 输出与退出码约定（面向 Agent 与脚本友好）

- **流分离**：`--json` 模式下，`stdout` 仅输出合法 JSON / NDJSON，严禁混入进度条、日志或警告；一切诊断信息与状态提示严格输出至 `stderr`。
- **统一退出码**：
  - `0`：成功
  - `2`：参数或本地配置错误
  - `3`：服务端 Token 鉴权失败（401 / 403）
  - `4`：飞书账号登录态失效（需执行 `larkport login`）
  - `5`：网络或远端服务不可达
  - `1`：其他业务/上游错误

### 8.3 命令矩阵

| 命令 | 典型用法 | 核心行为 |
| :--- | :--- | :--- |
| `serve` | `larkport serve --config /data/server.toml` | 启动远端服务端（Docker 入口命令） |
| `health` | `larkport health [--url http://127.0.0.1:8787]` | 探测服务端存活状态（供 Docker `HEALTHCHECK` 与运维脚本使用） |
| `status` | `larkport status [--json]` | 查看服务端版本、最新 `seq_id` 与各账号运行摘要 |
| `config` | `larkport config set --url ... --token ... --account work` | 初始化/切换远端地址、端口与密钥 |
| `login` | `larkport login [--account work] [--region feishu\|lark]` | 调远端开启扫码会话，**在本地终端直接打印二维码**并等待确认 |
| `accounts` | `larkport accounts list [--json]` | 查看远端多账号在线状态与错误信息 |
| `watch` | `larkport watch --cursor-file ~/.larkport/work.seq [--from-now] [--json]` | **核心事件流命令**：连接远端 SSE，内部自动处理断网指数退避重连、心跳超时重建与游标原子更新，向 `stdout` 稳定吐出 NDJSON |
| `replay` | `larkport replay --last 100 [--chat <id>] --json` | 拉取历史事件 NDJSON，直接通过管道喂给监听脚本做 `--dry-run` 验证 |
| `chats` | `larkport chats [--query 研发] [--refresh] [--json]` | 查询会话列表并拿到 `chat_id`（支持自动展开折叠盒子与解析私聊显示名） |
| `p2p` | `larkport p2p <user_id> [--json]` | 打开或创建与目标用户的单聊会话并返回 `chat_id` |
| `history` | `larkport history <chat_id> [--limit 20] [--before <pos>] [--json]` | 拉取指定会话最近消息上下文 |
| `search` | `larkport search "张三" [--scope users\|chats\|messages] [--json]` | 搜人、搜群、搜历史消息 |
| `send` | `larkport send --chat <id> (--text ... \| --markdown ... \| --file ... \| --image ...) [--at <uid:name>] [--root <id>] [--quote <id>] [--json]` | 主动发消息；传 `--file`/`--image` 时 CLI 自动先流式上传再发送 |
| `reply` | `larkport reply <msg_id> (--text ... \| --markdown ...) [--mode thread\|quote] [--json]` | 基于消息 ID 快捷回复（自动查找原 `chat_id` 与话题锚点） |
| `react` | `larkport react <msg_id> OK` | 给指定消息加表情回应 |
| `recall` | `larkport recall <msg_id>` | 撤回消息 |
| `forward` | `larkport forward --to <chat_id> [--merge] <msg_id...>` | 逐条或合并转发消息 |
| `download` | `larkport download --chat <id> --msg <id> --key <media_key> -o <path>` | 从远端拉取消息图片或文件到本地磁盘 |
| `raw-rpc` | `larkport raw-rpc chats.PullChatChattersRequest --payload '{...}' [--json]` | 动态反射直调底层 `/im/gateway/` RPC |

---

## 9. Agent Skill 与监听脚本工作流规范

### 9.1 `SKILL.md` 职责设计

`skills/larkport/SKILL.md` 安装到通用 Agent 后，只需承载两类精炼指令：

1. **主动操作飞书速查**：教会 Agent 用 `larkport chats / search / history / download / send / reply / react`（统一加 `--json`）查上下文、下附件和发回复，并强调发消息前的礼仪与防重复发送约定。
2. **监听脚本编写与验证规范**：教会 Agent 在用户提出“帮我监听某个群/某类消息并唤醒你”时，按标准模式生成脚本并先回放测试，绝不手写底层 HTTP/WS 重连逻辑。

### 9.2 本地监听脚本标准范式

由 Agent 按用户自然语言需求生成的本地监听脚本（以 Python 3.14+ 为例，通常 40~80 行）只需做四件事：消费 `larkport watch` 管道、执行确定性过滤与防抖、按需做零 Token 机械处理、命中时唤醒目标 Agent。

```python
# 范式示意：支持 --dry-run 与 larkport replay 配合验证
# 正式运行：python watcher.py
# 回放测试：larkport replay --last 100 --json | python watcher.py --dry-run
```

核心处理链路：

1. **输入源切换**：`--dry-run` 模式直接逐行读 `sys.stdin`；正式模式以子进程拉起 `larkport watch --cursor-file ./cursor.seq --json` 逐行读 `stdout`（断网自动重连与断点续传由 CLI 透明保证）。
2. **硬过滤（零 Token）**：
   - `event["event_type"] != "message.received"` → 单独处理 `account.status_changed` 提醒，其余跳过；
   - `event["data"]["flags"]["sent_by_larkport"]` 为真 → 必跳（防自回环）；
   - `event["delivery_mode"] == "backfill"` 且消息时间过旧 → 跳过或仅记录日志；
   - 按用户定制条件过滤（目标 `chat_id` 白名单、发送人、`at_me`、关键词/正则、忽略“收到/+1”等短句）。
3. **同会话防抖聚合（可选）**：对同一 `chat_id` 3 秒内连发的多条消息拼成一个批次，避免短时间连续唤醒多个 Agent 互相冲突。
4. **唤醒动作（由脚本按宿主自由选用）**：
   - **Antigravity 桌面可见模式**：调用本地 `ConversationService/CreateConversation`，携带 `tags: ["larkport"]` 与结构化唤醒 Prompt，在桌面端实时可见并可人工接管；
   - **Antigravity / Claude Code / Codex 无头模式**：调用 `agy` / `claude -p` / `codex exec` 或 SDK 执行任务；
   - **唤醒 Prompt 约定**：注入触发消息 JSON、顺带拉取的最近 N 条 `larkport history` 摘要（以及按需下载的附件本地路径），并明确告知 Agent：“你由飞书新消息唤醒；如需回应请自行调用 `larkport reply` / `larkport send`，无需回应可直接静默结束。”

---

## 10. Docker 部署与安全运维

### 10.1 服务端配置文件（`/data/server.toml`）

```toml
[server]
bind = "0.0.0.0:8787"
data_dir = "/data"
# 单个 Bearer API 密钥（优先经环境变量 LARKPORT_TOKEN 注入，亦可直接配置 auth_token）
auth_token_env = "LARKPORT_TOKEN"
# auth_token = "lp_xxxxxxxxxxxxxxxx"
# 用于加密落盘的飞书凭证（32 字节 Hex，亦可经环境变量 LARKPORT_MASTER_KEY 注入）
master_key_env = "LARKPORT_MASTER_KEY"

[storage]
event_retention_days = 30
media_cache_max_mb = 512
media_cache_ttl_hours = 24

[feishu]
backfill_interval_sec = 120
send_rate_limit_per_min = 30
send_jitter_ms = [150, 600]
# 可选出口代理（国内账号部署于海外主机时建议配置）
# proxy_url = "socks5://user:pass@host:1080"
```

### 10.2 `docker-compose.yml` 参考模板

```yaml
services:
  larkport:
    build:
      context: .
      dockerfile: Dockerfile
    image: larkport:latest
    container_name: larkport
    restart: unless-stopped
    command: ["serve", "--config", "/data/server.toml"]
    ports:
      - "127.0.0.1:8787:8787"
    environment:
      RUST_LOG: info
      LARKPORT_MASTER_KEY: ${LARKPORT_MASTER_KEY}
      LARKPORT_TOKEN: ${LARKPORT_TOKEN}
    volumes:
      - ./data:/data
    read_only: true
    tmpfs:
      - /tmp
    healthcheck:
      test: ["CMD", "/usr/local/bin/larkport", "health", "--url", "http://127.0.0.1:8787"]
      interval: 30s
      timeout: 5s
      retries: 3
```

### 10.3 反向代理与网络注意事项

- **SSE 禁缓冲**：经由 Nginx / Caddy 暴露公网 HTTPS 时，必须对 `/api/v1/events/stream` 关闭响应缓冲并调长读超时（Nginx 设置 `proxy_buffering off; proxy_cache off; proxy_read_timeout 3600s;`；Caddy 设置 `flush_interval -1`），避免事件流卡顿或被代理掐断。
- **内网优先**：个人使用场景推荐结合 Tailscale / WireGuard 内网直连远端端口，免公网暴露；公网部署务必通过反代启用 TLS。
- **IP 归属地与风控**：登录国内 `feishu.cn` 账号时，建议容器部署在国内云主机或家庭 NAS，或通过 `proxy_url` 固定合规出口 IP，避免频繁跨国 IP 漂移触发二次验证。

---

## 11. 分阶段实施路线图

| 阶段 | 核心交付物 | 验收标准 |
| :--- | :--- | :--- |
| **M0：工程基建与协议源头** | Cargo Workspace 骨架、`tools/proto-extractor` 独立协议抽取工具链、单元测试基线 | 能从飞书 Web 公开前端稳定产出 `descriptor.bin` 与 `cmd_map.json`，`cargo test` 全绿 |
| **M1：Rust 飞书协议核心** | `larkport-proto` + `larkport-feishu`（双区配置、纯 HTTP 扫码、Frontier WS `cmd 6/6000/134`、网关发文本/富文本、凭证加密） | 独立集成测试可完成扫码登录、实时收消息并成功回复 |
| **M2：C/S 闭环与 Docker 化** | `larkport-core`（SQLite WAL + `seq_id` + 缺口补拉 + 防回环）+ `larkport-server`（HTTP/SSE + 鉴权）+ `larkport-cli`（`login`/`watch`/`replay`/`chats`/`history`/`send`/`reply`）+ Docker 构建 | 远端容器部署跑通；本地终端扫码、断网恢复后 `watch` 无漏续传、`replay` 回放验证通过 |
| **M3：富媒体与协同完备化** | 多图富文本 AST、图片/文件流式上传下载与缓存、撤回/转发/表情/搜索、多账号池、限流抖动、`raw/rpc` 逃生舱 | 支持图文混合、大文件收发、话题群与普通群回复无异常、多账号稳定长跑 |
| **M4：Agent 生态与开源发布** | `skills/larkport/SKILL.md`、Antigravity / Claude Code / Codex 监听脚本配方、GitHub Actions 多平台二进制与多架构 Docker 镜像发布 | 新用户 5 分钟内完成 Docker 启动 + 本地 CLI 绑定 + 挂载 Skill 实现飞书读写与消息唤醒 |
