use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::{LarkPortError, Result};

/// Default environment variable carrying the single server Bearer API token.
pub const DEFAULT_AUTH_TOKEN_ENV: &str = "LARKPORT_TOKEN";
/// Default environment variable carrying the 32-byte hex master key for credential encryption.
pub const DEFAULT_MASTER_KEY_ENV: &str = "LARKPORT_MASTER_KEY";
/// Environment variable overriding the CLI server URL.
pub const ENV_LARKPORT_URL: &str = "LARKPORT_URL";
/// Environment variable overriding the CLI Bearer token.
pub const ENV_LARKPORT_TOKEN: &str = "LARKPORT_TOKEN";
/// Environment variable overriding the CLI target account alias.
pub const ENV_LARKPORT_ACCOUNT: &str = "LARKPORT_ACCOUNT";
/// Environment variable selecting a CLI profile name.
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

/// Server runtime configuration (`server.toml`).
///
/// Uses a single Bearer API secret (`server.auth_token` or env `LARKPORT_TOKEN`)
/// protecting every `/api/v1/*` endpoint except `GET /api/v1/health`.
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    /// Parses a [`ServerConfig`] from a TOML string and validates basic invariants.
    pub fn from_toml_str(input: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(input).map_err(|err| {
            LarkPortError::InvalidArgument(format!("failed to parse server config TOML: {err}"))
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Reads and parses a [`ServerConfig`] from disk.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path_ref = path.as_ref();
        let raw = fs::read_to_string(path_ref).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "failed to read server config '{}': {err}",
                path_ref.display()
            ))
        })?;
        Self::from_toml_str(&raw)
    }

    /// Validates non-secret structural fields of the server config.
    pub fn validate(&self) -> Result<()> {
        if self.server.bind.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "server.bind must not be empty".to_owned(),
            ));
        }
        if self.feishu.send_jitter_ms[0] > self.feishu.send_jitter_ms[1] {
            return Err(LarkPortError::InvalidArgument(
                "feishu.send_jitter_ms min must be <= max".to_owned(),
            ));
        }
        Ok(())
    }

    /// Resolves the single Bearer API token from the process environment or config file.
    ///
    /// Precedence: non-empty env var (`server.auth_token_env`, defaulting to `LARKPORT_TOKEN`)
    /// overrides `server.auth_token`.
    pub fn resolve_auth_token(&self) -> Result<String> {
        self.resolve_auth_token_with(|name| std::env::var(name).ok())
    }

    /// Testable variant of [`Self::resolve_auth_token`] using an injected env lookup.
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
            "missing server Bearer auth token: set environment variable '{}' or 'server.auth_token'",
            self.server.auth_token_env
        )))
    }

    /// Resolves the optional 32-byte master encryption key from env or config.
    ///
    /// Returns `Ok(None)` when neither source is configured (allowing the server to
    /// generate and persist a local master key in `data_dir`). Returns an error if a
    /// key is provided but is not valid 64-character hex (32 bytes).
    pub fn resolve_master_key(&self) -> Result<Option<[u8; 32]>> {
        self.resolve_master_key_with(|name| std::env::var(name).ok())
    }

    /// Testable variant of [`Self::resolve_master_key`] using an injected env lookup.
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
                "invalid master key hex (expected 64 hex chars / 32 bytes): {err}"
            ))
        })?;
        let key: [u8; 32] = decoded.try_into().map_err(|v: Vec<u8>| {
            LarkPortError::InvalidArgument(format!(
                "invalid master key length: expected 32 bytes, got {} bytes",
                v.len()
            ))
        })?;
        Ok(Some(key))
    }
}

/// Single connection profile inside [`CliConfig`].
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

/// Local thin-CLI configuration (`config.toml`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliConfig {
    #[serde(default)]
    pub default_profile: Option<String>,
    #[serde(default)]
    pub profiles: BTreeMap<String, CliProfile>,
}

/// Explicit CLI flag overrides passed into [`CliConfig::resolve`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliOverrides {
    pub profile: Option<String>,
    pub url: Option<String>,
    pub token: Option<String>,
    pub account: Option<String>,
    pub timeout_sec: Option<u64>,
}

/// Fully resolved CLI connection parameters after applying CLI flags > env vars > config file.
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
    /// Parses a [`CliConfig`] from TOML text.
    pub fn from_toml_str(input: &str) -> Result<Self> {
        toml::from_str(input).map_err(|err| {
            LarkPortError::InvalidArgument(format!("failed to parse CLI config TOML: {err}"))
        })
    }

    /// Reads a [`CliConfig`] from disk. Returns an empty default config if the file does not exist.
    pub fn from_file_or_default(path: impl AsRef<Path>) -> Result<Self> {
        let path_ref = path.as_ref();
        match fs::read_to_string(path_ref) {
            Ok(raw) => Self::from_toml_str(&raw),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(err) => Err(LarkPortError::InvalidArgument(format!(
                "failed to read CLI config '{}': {err}",
                path_ref.display()
            ))),
        }
    }

    /// Serializes this [`CliConfig`] to pretty TOML.
    pub fn to_toml_string(&self) -> Result<String> {
        toml::to_string_pretty(self).map_err(|err| {
            LarkPortError::Internal(format!("failed to serialize CLI config TOML: {err}"))
        })
    }

    /// Resolves effective connection settings using process environment variables.
    ///
    /// Precedence: CLI flags > env (`LARKPORT_PROFILE`, `LARKPORT_URL`, `LARKPORT_TOKEN`,
    /// `LARKPORT_ACCOUNT`) > selected profile in `config.toml`.
    pub fn resolve(&self, overrides: &CliOverrides) -> Result<ResolvedCliProfile> {
        self.resolve_with(overrides, |name| std::env::var(name).ok())
    }

    /// Testable variant of [`Self::resolve`] using an injected env lookup.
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
                        "CLI profile '{name}' not found in config"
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
                    "missing server URL: pass --url, set LARKPORT_URL, or run 'larkport config set'"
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
