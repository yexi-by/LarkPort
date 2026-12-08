use std::path::PathBuf;

use clap::{ArgGroup, Args, Parser, Subcommand, ValueEnum};
use larkport_types::{HistorySource, Region, ReplyMode, SearchScope};

/// Unified LarkPort binary providing both `larkport serve` and thin client commands.
#[derive(Debug, Parser)]
#[command(
    name = "larkport",
    version = larkport_types::VERSION,
    about = "LarkPort bidirectional Feishu / Lark IM port"
)]
pub struct Cli {
    /// Emit machine-readable JSON / NDJSON to stdout (diagnostics strictly to stderr).
    #[arg(long, global = true)]
    pub json: bool,

    /// Remote LarkPort server base URL (overrides LARKPORT_URL and config.toml).
    #[arg(long, global = true)]
    pub url: Option<String>,

    /// Server Bearer API token (overrides LARKPORT_TOKEN and config.toml).
    #[arg(long, global = true)]
    pub token: Option<String>,

    /// Target Feishu/Lark account alias (overrides LARKPORT_ACCOUNT and profile default).
    #[arg(long, global = true)]
    pub account: Option<String>,

    /// Configuration profile name in config.toml (overrides LARKPORT_PROFILE).
    #[arg(long, global = true)]
    pub profile: Option<String>,

    /// HTTP request timeout in seconds (overrides profile timeout_sec).
    #[arg(long, global = true)]
    pub timeout: Option<u64>,

    /// Path to local CLI config.toml (overrides LARKPORT_CONFIG and platform default).
    #[arg(long = "cli-config", global = true, value_name = "PATH")]
    pub cli_config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Run the LarkPort HTTP + SSE server daemon.
    Serve(ServeArgs),

    /// Check remote server liveness via public /api/v1/health (no token required).
    Health,

    /// Show server version, uptime, latest seq_id, and account summary.
    Status,

    /// Manage local CLI profiles in config.toml.
    Config(ConfigArgs),

    /// Authenticate a Feishu / Lark account via terminal QR code or Cookie import.
    Login(LoginArgs),

    /// Inspect or manage configured Feishu / Lark accounts on the server.
    Accounts(AccountsArgs),

    /// Stream real-time events via SSE with auto-reconnect and atomic cursor persistence.
    Watch(WatchArgs),

    /// Replay historical events from SQLite (ideal for piping into watcher --dry-run).
    Replay(ReplayArgs),

    /// List known or recently active chats.
    Chats(ChatsArgs),

    /// Fetch message history for a chat.
    History(HistoryArgs),

    /// Search users, chats, and messages.
    Search(SearchArgs),

    /// Create or open a P2P chat with a user_id.
    P2p(P2pArgs),

    /// Send text, Markdown, image, or file messages.
    Send(SendArgs),

    /// Reply to an existing message (auto-resolving chat_id & thread anchor if needed).
    Reply(ReplyArgs),

    /// Add or remove an emoji reaction on a message.
    React(ReactArgs),

    /// Recall a sent message.
    Recall(RecallArgs),

    /// Forward one or more messages to another chat.
    Forward(ForwardArgs),

    /// Explicitly mark messages in a chat as read.
    Read(ReadArgs),

    /// Download a message attachment or image to local disk.
    Download(DownloadArgs),

    /// Invoke an arbitrary /im/gateway/ command via dynamic protobuf reflection.
    #[command(name = "raw-rpc")]
    RawRpc(RawRpcArgs),
}

#[derive(Debug, Args)]
pub struct ServeArgs {
    /// Path to server configuration TOML file.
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
    /// Initialize a new config.toml file.
    Init {
        /// Overwrite existing config file if present.
        #[arg(long)]
        force: bool,
    },
    /// Create or update fields on a profile in config.toml.
    Set {
        /// Make the updated profile the active default_profile.
        #[arg(long)]
        set_default: bool,
    },
    /// Display configured profiles (tokens redacted unless --reveal is passed).
    Show {
        /// Reveal raw API tokens in output.
        #[arg(long)]
        reveal: bool,
    },
    /// Switch the active default_profile.
    Use {
        /// Name of the profile to activate.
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
    /// Account region (`feishu` for domestic feishu.cn, `lark` for international larksuite.com).
    #[arg(long, value_enum, default_value_t = RegionArg::Feishu)]
    pub region: RegionArg,

    /// Import a browser Cookie string directly instead of QR code login.
    #[arg(long)]
    pub cookie: Option<String>,

    /// Long-poll wait duration in seconds for each QR status poll request.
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
    /// List all accounts registered on the server.
    List,
    /// Show status for a specific account (or all accounts if omitted).
    Status {
        /// Optional account alias (falls back to --account).
        account_id: Option<String>,
    },
    /// Trigger reconnect and backfill for an account.
    Reconnect {
        /// Optional account alias (falls back to --account / default_account).
        account_id: Option<String>,
    },
    /// Stop and remove an account from the server.
    Remove {
        /// Account alias to remove (falls back to --account / LARKPORT_ACCOUNT).
        account_id: Option<String>,
        /// Also purge persisted messages and events for this account.
        #[arg(long)]
        purge_data: bool,
    },
}

#[derive(Debug, Args)]
pub struct WatchArgs {
    /// Path to atomic cursor file storing the last emitted seq_id.
    #[arg(long, value_name = "PATH")]
    pub cursor_file: Option<PathBuf>,

    /// Start streaming strictly after this seq_id.
    #[arg(long, conflicts_with = "from_now")]
    pub since: Option<u64>,

    /// On initial start (when cursor file does not yet exist), only receive events after now.
    #[arg(long, conflicts_with = "since")]
    pub from_now: bool,

    /// Exclude gap-backfill events (`delivery_mode = "backfill"`).
    #[arg(long)]
    pub no_backfill: bool,

    /// Emit server heartbeat frames to stdout (filtered out by default).
    #[arg(long)]
    pub include_heartbeats: bool,

    /// Subscribe to all accounts even if a default_account is configured in config.toml.
    #[arg(long)]
    pub all_accounts: bool,
}

#[derive(Debug, Args)]
pub struct ReplayArgs {
    /// Maximum number of recent events to return.
    #[arg(long)]
    pub last: Option<usize>,

    /// Filter events to a specific chat_id.
    #[arg(long)]
    pub chat: Option<String>,

    /// Return events strictly after this seq_id.
    #[arg(long)]
    pub since: Option<u64>,

    /// Return events at or after this RFC3339 timestamp.
    #[arg(long, value_name = "RFC3339")]
    pub since_time: Option<String>,

    /// Return events at or before this RFC3339 timestamp.
    #[arg(long, value_name = "RFC3339")]
    pub until_time: Option<String>,
}

#[derive(Debug, Args)]
pub struct ChatsArgs {
    /// Fuzzy name query filter.
    #[arg(long)]
    pub query: Option<String>,

    /// Maximum number of chats to return.
    #[arg(long)]
    pub limit: Option<usize>,

    /// Force refresh from upstream Feishu / Lark inbox before returning.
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
    /// Target chat ID.
    pub chat_id: String,

    /// Maximum number of messages to return.
    #[arg(long)]
    pub limit: Option<usize>,

    /// Fetch messages strictly before this chat position.
    #[arg(long)]
    pub before: Option<i64>,

    /// History retrieval source policy (`auto`, `local`, or `remote`).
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
    /// Search query string.
    pub query: String,

    /// Search scope (`all`, `users`, `chats`, or `messages`).
    #[arg(long, value_enum, default_value_t = SearchScopeArg::All)]
    pub scope: SearchScopeArg,

    /// Maximum hits per category.
    #[arg(long)]
    pub limit: Option<usize>,
}

#[derive(Debug, Args)]
pub struct P2pArgs {
    /// Target Feishu/Lark user_id.
    pub user_id: String,
}

#[derive(Debug, Args)]
#[command(group(
    ArgGroup::new("body")
        .required(true)
        .multiple(false)
        .args(["text", "markdown", "file", "image"])
))]
pub struct SendArgs {
    /// Target chat ID.
    #[arg(long)]
    pub chat: String,

    /// Plain text message body.
    #[arg(long)]
    pub text: Option<String>,

    /// Markdown rich-text message body.
    #[arg(long)]
    pub markdown: Option<String>,

    /// Path to a local file to upload and send.
    #[arg(long, value_name = "PATH")]
    pub file: Option<PathBuf>,

    /// Path to a local image to upload and send.
    #[arg(long, value_name = "PATH")]
    pub image: Option<PathBuf>,

    /// Optional title for `--markdown` post messages.
    #[arg(long)]
    pub title: Option<String>,

    /// Explicit `@` mention in `<user_id>:<display_name>` format (repeatable).
    #[arg(long = "at", value_name = "UID:NAME")]
    pub mentions: Vec<String>,

    /// Reply into a thread anchored at this root message ID.
    #[arg(long, conflicts_with = "quote")]
    pub root: Option<String>,

    /// Quote-reply to this message ID in the main timeline.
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
    /// Target message ID to reply to.
    pub msg_id: String,

    /// Plain text reply body.
    #[arg(long)]
    pub text: Option<String>,

    /// Markdown rich-text reply body.
    #[arg(long)]
    pub markdown: Option<String>,

    /// Optional title for `--markdown` post replies.
    #[arg(long)]
    pub title: Option<String>,

    /// Reply mode (`thread` or `quote`). Auto-detected from message thread scope when omitted.
    #[arg(long, value_enum)]
    pub mode: Option<ReplyModeArg>,

    /// Target chat ID (if omitted, automatically looked up via GET /api/v1/messages/{msg_id}).
    #[arg(long)]
    pub chat: Option<String>,

    /// Explicit `@` mention in `<user_id>:<display_name>` format (repeatable).
    #[arg(long = "at", value_name = "UID:NAME")]
    pub mentions: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ReactArgs {
    /// Target message ID.
    pub msg_id: String,

    /// Reaction key (e.g. `OK`, `THUMBSUP`).
    pub reaction: String,

    /// Remove the reaction instead of adding it.
    #[arg(long)]
    pub remove: bool,
}

#[derive(Debug, Args)]
pub struct RecallArgs {
    /// Message ID to recall.
    pub msg_id: String,
}

#[derive(Debug, Args)]
pub struct ForwardArgs {
    /// Destination chat ID.
    #[arg(long = "to")]
    pub to_chat_id: String,

    /// Combine messages into a single merged-forward bundle.
    #[arg(long)]
    pub merge: bool,

    /// Message IDs to forward.
    #[arg(required = true, num_args = 1..)]
    pub msg_ids: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ReadArgs {
    /// Target chat ID.
    pub chat_id: String,

    /// Highest message position to mark as read.
    #[arg(long)]
    pub max_position: Option<i64>,

    /// Specific message IDs to mark as read (repeatable).
    #[arg(long = "msg", value_name = "MSG_ID")]
    pub msg_ids: Vec<String>,
}

#[derive(Debug, Args)]
pub struct DownloadArgs {
    /// Chat ID containing the message.
    #[arg(long)]
    pub chat: String,

    /// Message ID containing the media attachment.
    #[arg(long)]
    pub msg: String,

    /// Media key from `content.attachments[].media_key`.
    #[arg(long)]
    pub key: String,

    /// Local output file path.
    #[arg(short = 'o', long = "output", value_name = "PATH")]
    pub output: PathBuf,
}

#[derive(Debug, Args)]
pub struct RawRpcArgs {
    /// Gateway command ID, canonical name, or alias (e.g. `chats.PullChatMembersRequest`).
    pub command: String,

    /// JSON request payload object (defaults to `{}`).
    #[arg(long)]
    pub payload: Option<String>,
}
