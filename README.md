# LarkPort

面向通用 AI Agent 的个人飞书 / Lark 双向通信端口（Bidirectional IM Port）。

`LarkPort` 采用 **远端 Docker 常驻 + 本地轻量 CLI + Agent Skill** 架构，通过纯飞书 / Lark Web 私有协议提供免开放平台审批的双向消息收发与实时事件流：

- **免开发者应用审批**：扫码登录个人飞书（`feishu.cn`）或国际版 Lark（`larksuite.com`）账号即可接入该账号可见的私聊、群聊与话题群，不受官方机器人权限与外群限制。
- **单二进制双模式 + 内嵌 Web 控制台**：同一个 Rust 编译产物 `larkport` 同时承担远端网关服务端（`larkport serve`，直接内嵌多账号管理与扫码登录中后台）与本地薄客户端（`larkport <command>`），零额外前端容器部署成本。
- **单密钥极简鉴权**：CLI 与 API 接口使用单一共享 Bearer 密钥（`LARKPORT_TOKEN`），Web 控制台通过同一密钥换取无状态签名 `HttpOnly + SameSite=Strict` 会话 Cookie，原生支持浏览器 SSE 实时流与内联媒体预览。
- **协议收敛，规则外置（Code-as-Rules）**：服务端与 CLI 负责断线重连、缺口补拉（Backfill）、富文本/多图归一化、防回环指纹与游标续传；本地监听过滤、防抖聚合与唤醒目标 Agent（Antigravity、Claude Code、Codex 或自定义脚本）完全交由轻量监听脚本自主控制。

---

## 系统架构

```mermaid
flowchart LR
    subgraph Upstream["飞书 / Lark Web 上游"]
        WS["Frontier WebSocket (wss)"]
        GW["IM Gateway RPC"]
        FS["File Service"]
    end

    subgraph Remote["远端 Docker 容器 (larkport serve)"]
        PROTO["协议层 (prost + prost-reflect)"]
        FEISHU["会话与传输池 (多账号 / 限流 / 缺口补拉)"]
        STORE["SQLite WAL (seq_id / 消息 / 防回环指纹)"]
        API["Axum HTTP + SSE (单密钥 Bearer 鉴权)"]
        FEISHU <--> PROTO
        FEISHU --> STORE
        STORE --> API
        API --> FEISHU
    end

    subgraph Local["本地工作机"]
        WATCH["larkport watch (自动重连 + 游标续传)"]
        SCRIPT["本地监听脚本 (白名单 / 防回环 / 防抖)"]
        AGENT["通用 Agent (Antigravity / Claude Code / Codex)"]
        CLI["larkport CLI + SKILL.md"]
        WATCH -->|"NDJSON"| SCRIPT
        SCRIPT -->|"按需唤醒"| AGENT
        AGENT -->|"自主决策后调用"| CLI
    end

    WS <--> FEISHU
    GW <--> FEISHU
    FS <--> FEISHU
    API -->|"SSE 事件流 (since_seq)"| WATCH
    CLI -->|"HTTP(S) REST / 媒体流"| API
```

---

## 远端 Docker 快速部署

### 1. 准备配置与密钥

```bash
# 1. 生成环境变量文件
cp .env.example .env

# 2. 生成两组 32 字节随机十六进制密钥，分别填入 .env 的 LARKPORT_TOKEN 与 LARKPORT_MASTER_KEY
openssl rand -hex 32
openssl rand -hex 32

# 3. 准备持久化数据目录与服务端配置
mkdir -p data
cp config/server.example.toml data/server.toml
```

### 2. 构建并启动容器

Linux 首次启动时，Compose 的一次性初始化服务将挂载目录本身的属主设为 10001:10001，保留目录内现有文件的归属。请确保 data/server.toml 可由该用户读取。

Dockerfile 采用多阶段纯 Rust 构建（协议编译基于纯 Rust `protox`，无需安装系统 `protoc`），运行时使用非 root `larkport` 用户、`read_only: true` 只读根文件系统，并将持久化数据挂载至 `/data`：

```bash
docker compose up -d --build
```

验证服务存活：

```bash
docker compose ps
curl -sS http://127.0.0.1:8787/api/v1/health
```

返回 `{"ok":true,"version":"..."}` 即表示服务端就绪。随后即可在浏览器打开 `http://127.0.0.1:8787`（或你的内网 / HTTPS 反代域名），输入 `LARKPORT_TOKEN` 进入内嵌的多账号管理与扫码登录中后台。

### Web 中后台控制台

服务端默认在根路径 `/` 提供内嵌 Web 中后台（支持暗色 / 浅色双主题与 `Ctrl/Cmd + K` 快捷命令面板），覆盖以下核心工作流：

- **多账号矩阵管理**：集中观测所有国内飞书（`feishu.cn`）与国际版 Lark（`larksuite.com`）账号的连接状态机、在线昵称、全局事件序号、错误告警，支持一键重连补拉与移除/清库。
- **浏览器扫码登录向导**：直接生成高清矢量二维码，长轮询实时反馈“等待扫码 → 已扫描待确认 → 上线运行”全链路状态，并内置 Cookie 应急导入页签。
- **实时事件流与历史回放**：基于原生 SSE 实时滚动监控入站消息与账号状态变更，支持按账号/事件类型/实时或补拉筛选，并在侧边抽屉查看结构化载荷与附件预览。
- **会话与消息工作台**：浏览会话与上下文历史、预览图片/下载附件、快捷引用/话题回复、表情回应、撤回以及发送文本/Markdown/图片/文件。
- **联系人与原始 RPC 调试**：查阅联系人资料、在线修改备注名、一键发起单聊，以及通过动态反射逃生舱调试任意飞书网关 RPC 命令。

> 若将国内 `feishu.cn` 账号部署在海外服务器，可在 `.env` 中配置 `HTTP_PROXY` / `HTTPS_PROXY`（或在 `data/server.toml` 中配置 `feishu.proxy_url`）以保持稳定的合规出口 IP。

---

## 本地 CLI 安装与扫码绑定

### 1. 安装本地 `larkport` CLI

- **方式 A：下载预编译二进制（推荐）**
  前往 [GitHub Releases](https://github.com/yexi-by/LarkPort/releases) 下载对应平台（`linux-x86_64` / `linux-aarch64` / `macos-aarch64` / `windows-x86_64`）的压缩包，解压后将 `larkport`（Windows 为 `larkport.exe`）加入 `PATH`。

- **方式 B：从源码编译**

```bash
# 如需一并内嵌 Web 控制台（推荐）
pnpm --dir web install --frozen-lockfile
pnpm --dir web build

cargo build --release --bin larkport
# 生成的二进制位于 target/release/larkport（Windows 为 target/release/larkport.exe），加入 PATH 即可
```

### 2. 配置远端地址与单密钥

```bash
larkport config set \
  --url https://lark.example.com \
  --token "<与服务端一致的 LARKPORT_TOKEN>" \
  --account work
```

也可通过环境变量临时覆盖：`LARKPORT_URL`、`LARKPORT_TOKEN`、`LARKPORT_ACCOUNT`、`LARKPORT_PROFILE`。

### 3. 本地终端远程扫码登录

执行 `login` 后，远端容器会发起飞书 Web 扫码流程并将二维码渲染在你的本地终端，用手机飞书扫码确认即可完成加密落盘与长连接启动：

```bash
# 国内版飞书
larkport login --account work --region feishu

# 国际版 Lark
larkport login --account intl --region lark
```

同一别名绑定首次登录的区域和飞书用户。重新认证请使用原账号，更换用户请用新别名。移除账号时保留归档也会保留绑定，显式清库后可复用别名。

检查服务与账号在线状态：

```bash
larkport status --json
larkport accounts list --json
```

---

## 常用主动操作命令

面向 Agent 或脚本调用时统一附加 `--json`（`stdout` 仅输出合法 JSON/NDJSON，日志均在 `stderr`）：

```bash
# 查询会话、单聊、历史消息、联系人与资料备注
larkport chats --refresh --query "研发" --json
larkport p2p <user_id> --json
larkport history <chat_id> --limit 20 --json
larkport search "报错" --scope messages --json
larkport contacts --limit 500 --json
larkport profile <user_id> --json
larkport alias <user_id> "<备注名>" --json

# 发送文本、Markdown、@人、图片、文件或个人名片
larkport send --chat <chat_id> --text "定位完成" --json
larkport send --chat <chat_id> --markdown "**根因**：连接池耗尽" --at "<user_id>:张三" --json
larkport send --chat <chat_id> --image ./error.png --json
larkport send --chat <chat_id> --file ./trace.log --json
larkport send --chat <chat_id> --user-card <user_id> --json

# 快捷回复（quote 引用 / thread 话题）、表情、撤回、转发、下载附件与动态 RPC
larkport reply <msg_id> --text "收到，正在排查" --mode quote --json
larkport react <msg_id> OK --json
larkport recall <msg_id> --json
larkport forward --to <target_chat_id> --merge <msg_id_1> <msg_id_2> --json
larkport download --chat <chat_id> --msg <msg_id> --key <media_key> -o ./file.bin --json
larkport raw-rpc chats.PullChatChattersRequest --payload '{"chatId":"<chat_id>","needChatters":true,"limit":20}' --json
```

退出码约定：`0` 成功、`2` 参数/配置错误、`3` 单密钥鉴权失败、`4` 飞书登录态失效（需重扫 `larkport login`）、`5` 网络/远端不可达、`1` 其他业务或上游错误。

---

## Agent Skill 与本地监听脚本工作流

本项目仅通过 **薄 CLI (`larkport`) + Agent Skill (`skills/larkport/SKILL.md`)** 对接各类通用 Agent，无需维护额外的中间服务进程。

### 1. 挂载 Agent Skill

将 [`skills/larkport`](skills/larkport/SKILL.md) 目录链接或复制到你的 Agent Skills 目录后，即可直接向 Agent 下达飞书读写指令或要求其定制本地监听脚本。

### 2. 用 `replay --dry-run` 先验证再上线

仓库提供了一套可复用、纯标准库（Python 3.14+）的监听脚本模块与模板：

- [`skills/larkport/examples/watcher_core.py`](skills/larkport/examples/watcher_core.py)：公共内核（零 Token 过滤引擎、同会话防抖、跨会话并发/同会话串行后台派发、`--no-backfill` 透传、Prompt 注入边界隔离与跨平台命令拆分）。
- [`skills/larkport/examples/antigravity_watcher.py`](skills/larkport/examples/antigravity_watcher.py)：支持 Antigravity **桌面可见会话**（`ConversationService/CreateConversation`，实时可见且可人工接管）与 **无头 CLI** 双唤醒模式。
- [`skills/larkport/examples/generic_watcher.py`](skills/larkport/examples/generic_watcher.py)：适配 Claude Code（`claude -p`）、Codex（`codex exec`）及任意自定义命令模板，内置可选的零 Token 本地 JSONL 归档。

上线前务必使用历史事件回放配合 `--dry-run` 校验白名单、防回环与防抖聚合效果：

```bash
# 1. 拉取最近 100 条历史事件干跑验证（不触发真实唤醒）
larkport replay --last 100 --json | python skills/larkport/examples/antigravity_watcher.py \
  --chat <chat_id> \
  --debounce-sec 3 \
  --mode desktop \
  --dry-run

# 2. 确认命中与合并批次符合预期后，启动正式常驻监听（也可用 --self-chat-only 只监听自聊）
python skills/larkport/examples/antigravity_watcher.py \
  --chat <chat_id> \
  --cursor-file ~/.larkport/work.seq \
  --mode desktop

# 通用 Agent（以 Claude Code / Codex 为例）
python skills/larkport/examples/generic_watcher.py \
  --chat <chat_id> \
  --cursor-file ~/.larkport/work.seq \
  --agent claude
```

所有参考监听脚本默认内置六项守卫：
1. **强制防回环**：丢弃 `data.flags.sent_by_larkport == true` 的事件。
2. **补拉可控**：显式处理 `delivery_mode == "backfill"`（默认仅放行近期补拉；配置 `drop` 时自动向 `larkport watch` 透传 `--no-backfill`）。
3. **显式白名单与角色过滤**：未传 `--chat`（或 `LARKPORT_WATCH_CHATS`）或 `--self-chat-only` 时拒绝启动，支持 `--sender` / `--ignore-bots` / `--at-me-only` 精细过滤，防止全群误唤醒。
4. **同会话防抖 + 并发隔离**：合并短时间连发消息，收到 `message.recalled` 自动撤出缓冲；后台派发采用跨会话并发、同会话串行队列，避免单个长任务阻塞其他会话监听。
5. **提示词注入隔离**：唤醒 Prompt 将飞书消息正文与标题显式包裹在不可信数据边界内，防止群内恶意文本诱导越权操作。
6. **自主回复决策**：唤醒 Prompt 明确由 Agent 自行决定静默结束还是调用 `larkport reply` / `larkport send`。

运行监听脚本单元测试：

```bash
python -m unittest discover -s skills/larkport/examples -v
```

---

## 反向代理与 SSE 禁缓冲配置

个人使用优先推荐经 Tailscale / WireGuard 等内网直连服务端端口；若需通过公网 HTTPS 反向代理暴露，必须对 SSE 端点 `/api/v1/events/stream` **关闭响应缓冲**并延长读超时，避免事件延迟或长连接被代理中断。

### Nginx 示例

```nginx
server {
    listen 443 ssl http2;
    server_name lark.example.com;

    # SSE 事件流专用路由：关闭缓冲并调长读超时
    location = /api/v1/events/stream {
        proxy_pass http://127.0.0.1:8787;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;

        proxy_buffering off;
        proxy_cache off;
        chunked_transfer_encoding on;
        proxy_read_timeout 3600s;
        proxy_send_timeout 3600s;
    }

    # 其余 REST 与媒体上传/下载接口
    location / {
        proxy_pass http://127.0.0.1:8787;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        client_max_body_size 100m;
    }
}
```

### Caddy 示例

```caddyfile
lark.example.com {
    reverse_proxy /api/v1/events/stream 127.0.0.1:8787 {
        flush_interval -1
    }

    reverse_proxy 127.0.0.1:8787
}
```

---

## 目录结构

```text
LarkPort/
├── Dockerfile                  # 多阶段纯 Rust 服务端镜像构建
├── docker-compose.yml          # 单密钥远端一键部署配置
├── .env.example                # 环境变量模板（单密钥 + 主密钥 + 可选代理）
├── config/
│   └── server.example.toml     # 服务端配置模板
├── crates/                     # Rust Workspace（协议 / 飞书传输 / 核心存储 / 服务端 / CLI）
├── web/                        # 内嵌多账号管理与扫码登录中后台（React 19 + Vite + Tailwind v4）
├── proto/                      # 核心 .proto 与抽取生成的二进制描述符
├── tools/proto-extractor/      # 独立实现的 TypeScript 协议与命令表抽取工具
├── skills/larkport/
│   ├── SKILL.md                # 通用 Agent 技能手册
│   └── examples/               # Antigravity / 通用监听脚本模板与单测
└── docs/
    └── architecture.md         # 详细架构与接口设计文档
```

---

## 开源协议与免责声明

- **开源协议**：本项目采用 [MIT](LICENSE-MIT) 与 [Apache-2.0](LICENSE-APACHE) 双重许可，可任选其一遵循。
- **免责声明**：本项目仅供个人学习、技术研究与获得明确授权的个人工作流自动化使用。使用者须自行遵守飞书 / Lark 平台服务条款及所在组织的信息安全规范；不得用于垃圾信息群发、未授权数据抓取或其他违规用途，因使用本项目产生的账号风控或合规风险由使用者自行承担。
