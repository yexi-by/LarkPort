use std::path::PathBuf;

use clap::{ArgGroup, Args, Parser, Subcommand, ValueEnum};
use larkport_types::{HistorySource, Region, ReplyMode, SearchScope};

/// LarkPort 统一可执行程序，同时提供 `larkport serve` 服务端与轻量客户端命令。
#[derive(Debug, Parser)]
#[command(
    name = "larkport",
    version = larkport_types::VERSION,
    about = "LarkPort 飞书 / Lark 双向 IM 接入工具"
)]
pub struct Cli {
    /// 向 stdout 输出机器可读的 JSON / NDJSON（诊断信息仅输出至 stderr）
    #[arg(long, global = true)]
    pub json: bool,

    /// 远端 LarkPort 服务端基础 URL（覆盖 LARKPORT_URL 与 config.toml）
    #[arg(long, global = true)]
    pub url: Option<String>,

    /// 服务端 Bearer API 令牌（覆盖 LARKPORT_TOKEN 与 config.toml）
    #[arg(long, global = true)]
    pub token: Option<String>,

    /// 目标飞书 / Lark 账号别名（覆盖 LARKPORT_ACCOUNT 与配置方案默认值）
    #[arg(long, global = true)]
    pub account: Option<String>,

    /// config.toml 中的配置方案名称（覆盖 LARKPORT_PROFILE）
    #[arg(long, global = true)]
    pub profile: Option<String>,

    /// HTTP 请求超时时间，单位秒（覆盖配置方案中的 timeout_sec）
    #[arg(long, global = true)]
    pub timeout: Option<u64>,

    /// 本地 CLI 配置文件 config.toml 路径（覆盖 LARKPORT_CONFIG 与系统默认路径）
    #[arg(long = "cli-config", global = true, value_name = "PATH")]
    pub cli_config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// 启动 LarkPort HTTP + SSE 服务端守护进程
    Serve(ServeArgs),

    /// 通过公开接口 /api/v1/health 检查远端服务存活状态（无需令牌）
    Health,

    /// 查看服务端版本、运行时长、最新 seq_id 及账号摘要
    Status,

    /// 管理 config.toml 中的本地 CLI 配置方案
    Config(ConfigArgs),

    /// 通过终端二维码或导入 Cookie 登录飞书 / Lark 账号
    Login(LoginArgs),

    /// 查看或管理服务端已注册的飞书 / Lark 账号
    Accounts(AccountsArgs),

    /// 通过 SSE 实时订阅事件流，支持自动重连与原子游标持久化
    Watch(WatchArgs),

    /// 从 SQLite 回放历史事件（适合通过管道传给 watcher --dry-run）
    Replay(ReplayArgs),

    /// 列出已知或近期活跃的会话
    Chats(ChatsArgs),

    /// 拉取指定会话的历史消息
    History(HistoryArgs),

    /// 搜索用户、会话与消息
    Search(SearchArgs),

    /// 与指定 user_id 创建或打开单聊会话
    P2p(P2pArgs),

    /// 发送纯文本、Markdown、图片、文件或个人名片消息
    Send(SendArgs),

    /// 回复已有消息（缺省时自动解析 chat_id 与话题锚点）
    Reply(ReplyArgs),

    /// 为消息添加或移除表情回应
    React(ReactArgs),

    /// 撤回已发送的消息
    Recall(RecallArgs),

    /// 将一条或多条消息转发至目标会话
    Forward(ForwardArgs),

    /// 显式将指定会话中的消息标记为已读
    Read(ReadArgs),

    /// 将消息附件或图片下载到本地磁盘
    Download(DownloadArgs),

    /// 拉取当前账号的飞书外部联系人列表
    Contacts(ContactsArgs),

    /// 查询指定用户的完整飞书资料页
    Profile(ProfileArgs),

    /// 设置或清空指定联系人的飞书备注名
    Alias(AliasArgs),

    /// 通过动态 Protobuf 反射调用任意 /im/gateway/ 网关命令
    #[command(name = "raw-rpc")]
    RawRpc(RawRpcArgs),
}

#[derive(Debug, Args)]
pub struct ServeArgs {
    /// 服务端配置文件 server.toml 的路径
    #[arg(long, value_name = "PATH", default_value = "/data/server.toml")]
    pub config: PathBuf,
}

#[derive(Debug, Args)]
pub struct ConfigArgs {
    #[command(subcommand)]
    pub action: ConfigCommand,
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// 初始化新的 config.toml 配置文件
    Init {
        /// 若配置文件已存在则强制覆盖
        #[arg(long)]
        force: bool,
    },
    /// 创建或更新 config.toml 中的配置方案字段
    Set {
        /// 将本次更新的配置方案设为默认（default_profile）
        #[arg(long)]
        set_default: bool,
    },
    /// 查看已保存的配置方案（默认隐藏令牌，传入 --reveal 可显示明文）
    Show {
        /// 在输出中显示完整明文 API 令牌
        #[arg(long)]
        reveal: bool,
    },
    /// 切换当前生效的 default_profile
    Use {
        /// 要启用的配置方案名称
        profile: String,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum RegionArg {
    Feishu,
    Lark,
}

impl From<RegionArg> for Region {
    fn from(value: RegionArg) -> Self {
        match value {
            RegionArg::Feishu => Self::Feishu,
            RegionArg::Lark => Self::Lark,
        }
    }
}

#[derive(Debug, Args)]
pub struct LoginArgs {
    /// 账号所属区域（`feishu` 对应国内版 feishu.cn，`lark` 对应国际版 larksuite.com）
    #[arg(long, value_enum, default_value_t = RegionArg::Feishu)]
    pub region: RegionArg,

    /// 直接导入浏览器 Cookie 字符串以跳过二维码扫码登录
    #[arg(long)]
    pub cookie: Option<String>,

    /// 每次轮询扫码状态的长轮询等待时长（秒）
    #[arg(long, default_value_t = 20)]
    pub poll_wait: u64,
}

#[derive(Debug, Args)]
pub struct AccountsArgs {
    #[command(subcommand)]
    pub action: AccountsCommand,
}

#[derive(Debug, Subcommand)]
pub enum AccountsCommand {
    /// 列出服务端已注册的全部账号
    List,
    /// 查看指定账号的状态（省略时列出全部账号）
    Status {
        /// 可选账号别名（省略时回退至 --account）
        account_id: Option<String>,
    },
    /// 触发指定账号重新连接并执行缺口补拉
    Reconnect {
        /// 可选账号别名（省略时回退至 --account / default_account）
        account_id: Option<String>,
    },
    /// 停止并从服务端移除指定账号
    Remove {
        /// 要移除的账号别名（省略时回退至 --account / LARKPORT_ACCOUNT）
        account_id: Option<String>,
        /// 同时清除该账号在服务端持久化的消息与事件数据
        #[arg(long)]
        purge_data: bool,
    },
}

#[derive(Debug, Args)]
pub struct WatchArgs {
    /// 原子游标文件路径，用于持久化最后已输出的 seq_id
    #[arg(long, value_name = "PATH")]
    pub cursor_file: Option<PathBuf>,

    /// 严格从此 seq_id 之后开始订阅事件
    #[arg(long, conflicts_with = "from_now")]
    pub since: Option<u64>,

    /// 首次启动（游标文件尚不存在）时，仅接收当前时刻之后产生的新事件
    #[arg(long, conflicts_with = "since")]
    pub from_now: bool,

    /// 排除缺口补拉事件（`delivery_mode = "backfill"`）
    #[arg(long)]
    pub no_backfill: bool,

    /// 将服务端心跳帧输出到 stdout（默认过滤心跳帧）
    #[arg(long)]
    pub include_heartbeats: bool,

    /// 即使 config.toml 中配置了 default_account，仍订阅全部账号的事件
    #[arg(long)]
    pub all_accounts: bool,
}

#[derive(Debug, Args)]
pub struct ReplayArgs {
    /// 最多返回的近期事件条数
    #[arg(long)]
    pub last: Option<usize>,

    /// 仅筛选指定 chat_id 的事件
    #[arg(long)]
    pub chat: Option<String>,

    /// 仅返回严格晚于此 seq_id 的事件
    #[arg(long)]
    pub since: Option<u64>,

    /// 仅返回不早于此 RFC3339 时间戳的事件
    #[arg(long, value_name = "RFC3339")]
    pub since_time: Option<String>,

    /// 仅返回不晚于此 RFC3339 时间戳的事件
    #[arg(long, value_name = "RFC3339")]
    pub until_time: Option<String>,
}

#[derive(Debug, Args)]
pub struct ChatsArgs {
    /// 会话名称模糊查询关键词
    #[arg(long)]
    pub query: Option<String>,

    /// 最多返回的会话数量
    #[arg(long)]
    pub limit: Option<usize>,

    /// 返回前强制向上游飞书 / Lark 刷新会话列表
    #[arg(long)]
    pub refresh: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum HistorySourceArg {
    Auto,
    Local,
    Remote,
}

impl From<HistorySourceArg> for HistorySource {
    fn from(value: HistorySourceArg) -> Self {
        match value {
            HistorySourceArg::Auto => Self::Auto,
            HistorySourceArg::Local => Self::Local,
            HistorySourceArg::Remote => Self::Remote,
        }
    }
}

#[derive(Debug, Args)]
pub struct HistoryArgs {
    /// 目标会话 ID
    pub chat_id: String,

    /// 最多返回的消息条数
    #[arg(long)]
    pub limit: Option<usize>,

    /// 仅拉取严格早于此会话位置（position）的消息
    #[arg(long)]
    pub before: Option<i64>,

    /// 历史消息获取策略（`auto`、`local` 或 `remote`）
    #[arg(long, value_enum, default_value_t = HistorySourceArg::Auto)]
    pub source: HistorySourceArg,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum SearchScopeArg {
    All,
    Users,
    Chats,
    Messages,
}

impl From<SearchScopeArg> for SearchScope {
    fn from(value: SearchScopeArg) -> Self {
        match value {
            SearchScopeArg::All => Self::All,
            SearchScopeArg::Users => Self::Users,
            SearchScopeArg::Chats => Self::Chats,
            SearchScopeArg::Messages => Self::Messages,
        }
    }
}

#[derive(Debug, Args)]
pub struct SearchArgs {
    /// 搜索关键词
    pub query: String,

    /// 搜索范围（`all`、`users`、`chats` 或 `messages`）
    #[arg(long, value_enum, default_value_t = SearchScopeArg::All)]
    pub scope: SearchScopeArg,

    /// 每个分类最多返回的命中数量
    #[arg(long)]
    pub limit: Option<usize>,
}

#[derive(Debug, Args)]
pub struct P2pArgs {
    /// 目标飞书 / Lark 用户 user_id
    pub user_id: String,
}

#[derive(Debug, Args)]
#[command(group(
    ArgGroup::new("body")
        .required(true)
        .multiple(false)
        .args(["text", "markdown", "file", "image", "user_card"])
))]
pub struct SendArgs {
    /// 目标会话 ID
    #[arg(long)]
    pub chat: String,

    /// 纯文本消息内容
    #[arg(long)]
    pub text: Option<String>,

    /// Markdown 富文本消息内容
    #[arg(long)]
    pub markdown: Option<String>,

    /// 要上传并发送的本地文件路径
    #[arg(long, value_name = "PATH")]
    pub file: Option<PathBuf>,

    /// 要上传并发送的本地图片路径
    #[arg(long, value_name = "PATH")]
    pub image: Option<PathBuf>,

    /// 要分享的联系人个人名片 user_id
    #[arg(long = "user-card", value_name = "USER_ID")]
    pub user_card: Option<String>,

    /// 配合 `--markdown` 富文本消息使用的可选标题
    #[arg(long)]
    pub title: Option<String>,

    /// 显式 `@` 提及成员，格式为 `<user_id>:<display_name>`（可重复指定）
    #[arg(long = "at", value_name = "UID:NAME")]
    pub mentions: Vec<String>,

    /// 向以此根消息 ID 为锚点的话题中回复
    #[arg(long, conflicts_with = "quote")]
    pub root: Option<String>,

    /// 在主时间线中引用回复此消息 ID
    #[arg(long, conflicts_with = "root")]
    pub quote: Option<String>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ReplyModeArg {
    Thread,
    Quote,
}

impl From<ReplyModeArg> for ReplyMode {
    fn from(value: ReplyModeArg) -> Self {
        match value {
            ReplyModeArg::Thread => Self::Thread,
            ReplyModeArg::Quote => Self::Quote,
        }
    }
}

#[derive(Debug, Args)]
#[command(group(
    ArgGroup::new("body")
        .required(true)
        .multiple(false)
        .args(["text", "markdown"])
))]
pub struct ReplyArgs {
    /// 要回复的目标消息 ID
    pub msg_id: String,

    /// 纯文本回复内容
    #[arg(long)]
    pub text: Option<String>,

    /// Markdown 富文本回复内容
    #[arg(long)]
    pub markdown: Option<String>,

    /// 配合 `--markdown` 富文本回复使用的可选标题
    #[arg(long)]
    pub title: Option<String>,

    /// 回复模式（`thread` 或 `quote`）；省略时依据原消息所属话题范围自动判断
    #[arg(long, value_enum)]
    pub mode: Option<ReplyModeArg>,

    /// 目标会话 ID（省略时自动通过 GET /api/v1/messages/{msg_id} 查询）
    #[arg(long)]
    pub chat: Option<String>,

    /// 显式 `@` 提及成员，格式为 `<user_id>:<display_name>`（可重复指定）
    #[arg(long = "at", value_name = "UID:NAME")]
    pub mentions: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ReactArgs {
    /// 目标消息 ID
    pub msg_id: String,

    /// 表情回应标识（例如 `OK`、`THUMBSUP`）
    pub reaction: String,

    /// 移除指定表情回应，而非添加
    #[arg(long)]
    pub remove: bool,
}

#[derive(Debug, Args)]
pub struct RecallArgs {
    /// 要撤回的消息 ID
    pub msg_id: String,
}

#[derive(Debug, Args)]
pub struct ForwardArgs {
    /// 目标转发会话 ID
    #[arg(long = "to")]
    pub to_chat_id: String,

    /// 将多条消息合并为一条合并转发消息发送
    #[arg(long)]
    pub merge: bool,

    /// 要转发的消息 ID 列表
    #[arg(required = true, num_args = 1..)]
    pub msg_ids: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ReadArgs {
    /// 目标会话 ID
    pub chat_id: String,

    /// 标记为已读的最高消息位置（position）
    #[arg(long)]
    pub max_position: Option<i64>,

    /// 要标记为已读的指定消息 ID（可重复指定）
    #[arg(long = "msg", value_name = "MSG_ID")]
    pub msg_ids: Vec<String>,
}

#[derive(Debug, Args)]
pub struct DownloadArgs {
    /// 消息所属的会话 ID
    #[arg(long)]
    pub chat: String,

    /// 包含目标附件的消息 ID
    #[arg(long)]
    pub msg: String,

    /// 来自 `content.attachments[].media_key` 的媒体标识
    #[arg(long)]
    pub key: String,

    /// 本地保存文件路径
    #[arg(short = 'o', long = "output", value_name = "PATH")]
    pub output: PathBuf,
}

#[derive(Debug, Args)]
pub struct ContactsArgs {
    /// 最多返回的联系人数（默认 200，上限 2000）
    #[arg(long)]
    pub limit: Option<usize>,
}

#[derive(Debug, Args)]
pub struct ProfileArgs {
    /// 目标飞书用户 ID
    pub user_id: String,
}

#[derive(Debug, Args)]
pub struct AliasArgs {
    /// 目标飞书用户 ID
    pub user_id: String,

    /// 要设置的备注名（传入空字符串可清空备注）
    pub alias: String,

    /// 可选备忘说明文本（设置时改用 PatchUserMemo 接口同步写入）
    #[arg(long)]
    pub memo: Option<String>,

    /// 可选联系人令牌（部分外部联系人场景由资料页返回）
    #[arg(long = "contact-token")]
    pub contact_token: Option<String>,
}

#[derive(Debug, Args)]
pub struct RawRpcArgs {
    /// 网关命令 ID、规范名称或别名（例如 `chats.PullChatChattersRequest`）
    pub command: String,

    /// JSON 请求负载对象（默认为 `{}`）
    #[arg(long)]
    pub payload: Option<String>,
}
