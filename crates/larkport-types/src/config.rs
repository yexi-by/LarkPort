use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::{LarkPortError, Result};

/// 承载服务端单令牌 Bearer API 密钥的默认环境变量名。
pub const DEFAULT_AUTH_TOKEN_ENV: &str = "LARKPORT_TOKEN";
/// 承载凭证加密用 32 字节十六进制主密钥的默认环境变量名。
pub const DEFAULT_MASTER_KEY_ENV: &str = "LARKPORT_MASTER_KEY";
/// 用于覆盖 CLI 服务端地址的环境变量名。
pub const ENV_LARKPORT_URL: &str = "LARKPORT_URL";
/// 用于覆盖 CLI Bearer 令牌的环境变量名。
pub const ENV_LARKPORT_TOKEN: &str = "LARKPORT_TOKEN";
/// 用于覆盖 CLI 目标账号别名的环境变量名。
pub const ENV_LARKPORT_ACCOUNT: &str = "LARKPORT_ACCOUNT";
/// 用于选择 CLI 配置文件 profile 名称的环境变量名。
pub const ENV_LARKPORT_PROFILE: &str = "LARKPORT_PROFILE";

fn default_bind() -> String {
    "0.0.0.0:8787".to_owned()
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("/data")
}

fn default_auth_token_env() -> String {
    DEFAULT_AUTH_TOKEN_ENV.to_owned()
}

fn default_master_key_env() -> String {
    DEFAULT_MASTER_KEY_ENV.to_owned()
}

const fn default_event_retention_days() -> u32 {
    30
}

const fn default_media_cache_max_mb() -> u64 {
    512
}

const fn default_media_cache_ttl_hours() -> u64 {
    24
}

const fn default_backfill_interval_sec() -> u64 {
    120
}

const fn default_send_rate_limit_per_min() -> u32 {
    30
}

const fn default_send_jitter_ms() -> [u64; 2] {
    [150, 600]
}

const fn default_cli_timeout_sec() -> u64 {
    30
}

/// 服务端运行时配置（`server.toml`）。
///
/// 使用单个 Bearer API 密钥（`server.auth_token` 或环境变量 `LARKPORT_TOKEN`）
/// 保护除 `GET /api/v1/health` 以外的所有 `/api/v1/*` 接口。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub server: ServerSection,
    #[serde(default)]
    pub storage: StorageSection,
    #[serde(default)]
    pub feishu: FeishuSection,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerSection {
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    #[serde(default)]
    pub auth_token: Option<String>,
    #[serde(default = "default_auth_token_env")]
    pub auth_token_env: String,
    #[serde(default)]
    pub master_key: Option<String>,
    #[serde(default = "default_master_key_env")]
    pub master_key_env: String,
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            data_dir: default_data_dir(),
            auth_token: None,
            auth_token_env: default_auth_token_env(),
            master_key: None,
            master_key_env: default_master_key_env(),
        }
    }
}

impl fmt::Debug for ServerSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerSection")
            .field("bind", &self.bind)
            .field("data_dir", &self.data_dir)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("auth_token_env", &self.auth_token_env)
            .field(
                "master_key",
                &self.master_key.as_ref().map(|_| "<redacted>"),
            )
            .field("master_key_env", &self.master_key_env)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageSection {
    #[serde(default = "default_event_retention_days")]
    pub event_retention_days: u32,
    #[serde(default = "default_media_cache_max_mb")]
    pub media_cache_max_mb: u64,
    #[serde(default = "default_media_cache_ttl_hours")]
    pub media_cache_ttl_hours: u64,
}

impl Default for StorageSection {
    fn default() -> Self {
        Self {
            event_retention_days: default_event_retention_days(),
            media_cache_max_mb: default_media_cache_max_mb(),
            media_cache_ttl_hours: default_media_cache_ttl_hours(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeishuSection {
    #[serde(default = "default_backfill_interval_sec")]
    pub backfill_interval_sec: u64,
    #[serde(default = "default_send_rate_limit_per_min")]
    pub send_rate_limit_per_min: u32,
    #[serde(default = "default_send_jitter_ms")]
    pub send_jitter_ms: [u64; 2],
    #[serde(default)]
    pub proxy_url: Option<String>,
    #[serde(default)]
    pub descriptor_path: Option<PathBuf>,
    #[serde(default)]
    pub cmd_map_path: Option<PathBuf>,
}

fn redact_proxy_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, suffix) = rest.split_at(authority_end);
        if let Some((_, host_port)) = authority.rsplit_once('@') {
            return format!("{scheme}://<redacted>@{host_port}{suffix}");
        }
        return trimmed.to_owned();
    }
    if trimmed.contains('@') {
        "<redacted>".to_owned()
    } else {
        trimmed.to_owned()
    }
}

impl fmt::Debug for FeishuSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FeishuSection")
            .field("backfill_interval_sec", &self.backfill_interval_sec)
            .field("send_rate_limit_per_min", &self.send_rate_limit_per_min)
            .field("send_jitter_ms", &self.send_jitter_ms)
            .field(
                "proxy_url",
                &self.proxy_url.as_deref().map(redact_proxy_url),
            )
            .field("descriptor_path", &self.descriptor_path)
            .field("cmd_map_path", &self.cmd_map_path)
            .finish()
    }
}

impl Default for FeishuSection {
    fn default() -> Self {
        Self {
            backfill_interval_sec: default_backfill_interval_sec(),
            send_rate_limit_per_min: default_send_rate_limit_per_min(),
            send_jitter_ms: default_send_jitter_ms(),
            proxy_url: None,
            descriptor_path: None,
            cmd_map_path: None,
        }
    }
}

impl ServerConfig {
    /// 从 TOML 字符串解析 [`ServerConfig`] 并校验基础配置约束。
    pub fn from_toml_str(input: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(input).map_err(|err| {
            LarkPortError::InvalidArgument(format!("解析服务端配置 TOML 失败：{err}"))
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// 从磁盘读取并解析 [`ServerConfig`]。
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path_ref = path.as_ref();
        let raw = fs::read_to_string(path_ref).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "读取服务端配置文件 '{}' 失败：{err}",
                path_ref.display()
            ))
        })?;
        Self::from_toml_str(&raw)
    }

    /// 校验服务端配置中的非敏感结构字段。
    pub fn validate(&self) -> Result<()> {
        if self.server.bind.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "server.bind 不能为空".to_owned(),
            ));
        }
        if self.feishu.send_jitter_ms[0] > self.feishu.send_jitter_ms[1] {
            return Err(LarkPortError::InvalidArgument(
                "feishu.send_jitter_ms 下限必须小于或等于上限".to_owned(),
            ));
        }
        Ok(())
    }

    /// 从进程环境变量或配置文件解析单个 Bearer API 令牌。
    ///
    /// 优先级：非空环境变量（`server.auth_token_env`，默认 `LARKPORT_TOKEN`）
    /// 高于配置文件中的 `server.auth_token`。
    pub fn resolve_auth_token(&self) -> Result<String> {
        self.resolve_auth_token_with(|name| std::env::var(name).ok())
    }

    /// [`Self::resolve_auth_token`] 的可测试变体，支持注入自定义环境变量查询函数。
    pub fn resolve_auth_token_with<F>(&self, env_get: F) -> Result<String>
    where
        F: Fn(&str) -> Option<String>,
    {
        if !self.server.auth_token_env.trim().is_empty()
            && let Some(val) = env_get(self.server.auth_token_env.trim())
            && !val.trim().is_empty()
        {
            return Ok(val.trim().to_owned());
        }

        if let Some(val) = &self.server.auth_token
            && !val.trim().is_empty()
        {
            return Ok(val.trim().to_owned());
        }

        Err(LarkPortError::InvalidArgument(format!(
            "缺少服务端 Bearer 鉴权令牌：请设置环境变量 '{}' 或配置 'server.auth_token'",
            self.server.auth_token_env
        )))
    }

    /// 从环境变量或配置文件解析可选的 32 字节主加密密钥。
    ///
    /// 两者均未配置时返回 `Ok(None)`（由服务端在 `data_dir` 自动生成并持久化本地主密钥）；
    /// 若已提供密钥但不是有效的 64 位十六进制字符串（32 字节），则返回错误。
    pub fn resolve_master_key(&self) -> Result<Option<[u8; 32]>> {
        self.resolve_master_key_with(|name| std::env::var(name).ok())
    }

    /// [`Self::resolve_master_key`] 的可测试变体，支持注入自定义环境变量查询函数。
    pub fn resolve_master_key_with<F>(&self, env_get: F) -> Result<Option<[u8; 32]>>
    where
        F: Fn(&str) -> Option<String>,
    {
        let raw = if !self.server.master_key_env.trim().is_empty()
            && let Some(val) = env_get(self.server.master_key_env.trim())
            && !val.trim().is_empty()
        {
            Some(val.trim().to_owned())
        } else {
            self.server
                .master_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };

        let Some(hex_key) = raw else {
            return Ok(None);
        };

        let decoded = hex::decode(&hex_key).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "主密钥十六进制格式无效（需要 64 位十六进制字符 / 32 字节）：{err}"
            ))
        })?;
        let key: [u8; 32] = decoded.try_into().map_err(|v: Vec<u8>| {
            LarkPortError::InvalidArgument(format!(
                "主密钥长度无效：需要 32 字节，实际为 {} 字节",
                v.len()
            ))
        })?;
        Ok(Some(key))
    }
}

/// [`CliConfig`] 中的单个连接配置项（profile）。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliProfile {
    pub url: String,
    pub token: String,
    #[serde(default)]
    pub default_account: Option<String>,
    #[serde(default = "default_cli_timeout_sec")]
    pub timeout_sec: u64,
}

impl fmt::Debug for CliProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CliProfile")
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("default_account", &self.default_account)
            .field("timeout_sec", &self.timeout_sec)
            .finish()
    }
}

/// 本地轻量 CLI 配置（`config.toml`）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliConfig {
    #[serde(default)]
    pub default_profile: Option<String>,
    #[serde(default)]
    pub profiles: BTreeMap<String, CliProfile>,
}

/// 传入 [`CliConfig::resolve`] 的显式 CLI 参数覆盖项。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliOverrides {
    pub profile: Option<String>,
    pub url: Option<String>,
    pub token: Option<String>,
    pub account: Option<String>,
    pub timeout_sec: Option<u64>,
}

/// 按“CLI 参数 > 环境变量 > 配置文件”优先级解析后的最终 CLI 连接参数。
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedCliProfile {
    pub profile_name: Option<String>,
    pub url: String,
    pub token: String,
    pub account: Option<String>,
    pub timeout_sec: u64,
}

impl fmt::Debug for ResolvedCliProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedCliProfile")
            .field("profile_name", &self.profile_name)
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("account", &self.account)
            .field("timeout_sec", &self.timeout_sec)
            .finish()
    }
}

impl CliConfig {
    /// 从 TOML 文本解析 [`CliConfig`]。
    pub fn from_toml_str(input: &str) -> Result<Self> {
        toml::from_str(input).map_err(|err| {
            LarkPortError::InvalidArgument(format!("解析 CLI 配置 TOML 失败：{err}"))
        })
    }

    /// 从磁盘读取 [`CliConfig`]；若文件不存在则返回默认空配置。
    pub fn from_file_or_default(path: impl AsRef<Path>) -> Result<Self> {
        let path_ref = path.as_ref();
        match fs::read_to_string(path_ref) {
            Ok(raw) => Self::from_toml_str(&raw),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(err) => Err(LarkPortError::InvalidArgument(format!(
                "读取 CLI 配置文件 '{}' 失败：{err}",
                path_ref.display()
            ))),
        }
    }

    /// 将 [`CliConfig`] 序列化为格式化 TOML 文本。
    pub fn to_toml_string(&self) -> Result<String> {
        toml::to_string_pretty(self).map_err(|err| {
            LarkPortError::Internal(format!("序列化 CLI 配置 TOML 失败：{err}"))
        })
    }

    /// 结合进程环境变量解析最终生效的连接配置。
    ///
    /// 优先级：CLI 参数 > 环境变量（`LARKPORT_PROFILE`、`LARKPORT_URL`、`LARKPORT_TOKEN`、
    /// `LARKPORT_ACCOUNT`）> `config.toml` 中选中的 profile。
    pub fn resolve(&self, overrides: &CliOverrides) -> Result<ResolvedCliProfile> {
        self.resolve_with(overrides, |name| std::env::var(name).ok())
    }

    /// [`Self::resolve`] 的可测试变体，支持注入自定义环境变量查询函数。
    pub fn resolve_with<F>(
        &self,
        overrides: &CliOverrides,
        env_get: F,
    ) -> Result<ResolvedCliProfile>
    where
        F: Fn(&str) -> Option<String>,
    {
        let non_empty_env = |name: &str| {
            env_get(name)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        };

        let explicit_profile = overrides
            .profile
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| non_empty_env(ENV_LARKPORT_PROFILE));

        let profile_name = explicit_profile.clone().or_else(|| {
            self.default_profile
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });

        let selected_profile = match &profile_name {
            Some(name) => match self.profiles.get(name) {
                Some(profile) => Some(profile),
                None if explicit_profile.is_some() => {
                    return Err(LarkPortError::InvalidArgument(format!(
                        "配置中未找到 CLI profile '{name}'"
                    )));
                }
                None => None,
            },
            None => None,
        };

        let raw_url = overrides
            .url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| non_empty_env(ENV_LARKPORT_URL))
            .or_else(|| selected_profile.map(|p| p.url.trim().to_owned()))
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                LarkPortError::InvalidArgument(
                    "缺少服务端 URL：请传入 --url、设置 LARKPORT_URL 或执行 'larkport config set'"
                        .to_owned(),
                )
            })?;

        let url = raw_url.trim_end_matches('/').to_owned();

        let token = overrides
            .token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| non_empty_env(ENV_LARKPORT_TOKEN))
            .or_else(|| selected_profile.map(|p| p.token.trim().to_owned()))
            .filter(|s| !s.is_empty())
            .unwrap_or_default();

        let account = overrides
            .account
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| non_empty_env(ENV_LARKPORT_ACCOUNT))
            .or_else(|| {
                selected_profile
                    .and_then(|p| p.default_account.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });

        let timeout_sec = overrides
            .timeout_sec
            .or_else(|| selected_profile.map(|p| p.timeout_sec))
            .unwrap_or(default_cli_timeout_sec());

        Ok(ResolvedCliProfile {
            profile_name,
            url,
            token,
            account,
            timeout_sec,
        })
    }
}
