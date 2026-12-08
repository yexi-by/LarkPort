use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use larkport_types::{CliConfig, CliOverrides, CliProfile, ResolvedCliProfile};
use serde::Serialize;

use crate::error::{CliError, CliResult};

/// 用于覆盖 CLI `config.toml` 文件路径的可选环境变量名。
pub const ENV_LARKPORT_CONFIG: &str = "LARKPORT_CONFIG";

const DEFAULT_PROFILE_NAME: &str = "default";
const DEFAULT_TIMEOUT_SEC: u64 = 30;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

/// 解析当前操作系统下的默认 `config.toml` 路径：
/// `<dirs::config_dir()>/larkport/config.toml`。
pub fn default_config_path() -> CliResult<PathBuf> {
    let base = dirs::config_dir().ok_or_else(|| {
        CliError::invalid_arg(
            "无法确定系统配置目录，请传入 --cli-config 或设置环境变量 LARKPORT_CONFIG",
        )
    })?;
    Ok(base.join("larkport").join("config.toml"))
}

/// 按显式参数、环境变量、系统默认路径的顺序解析生效的 `config.toml` 路径。
pub fn resolve_config_path<F>(explicit: Option<&Path>, env_get: F) -> CliResult<PathBuf>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(path) = explicit {
        return Ok(path.to_path_buf());
    }
    if let Some(env_path) = env_get(ENV_LARKPORT_CONFIG) {
        let trimmed = env_path.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }
    default_config_path()
}

/// 解析可选的 `config.toml` 路径；若未传入显式参数与 `LARKPORT_CONFIG`，
/// 且系统配置目录不可用（例如未设置 `HOME` 的容器健康检查环境），则返回 `None`。
#[must_use]
pub fn resolve_optional_config_path<F>(explicit: Option<&Path>, env_get: F) -> Option<PathBuf>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(path) = explicit {
        return Some(path.to_path_buf());
    }
    if let Some(env_path) = env_get(ENV_LARKPORT_CONFIG) {
        let trimmed = env_path.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    default_config_path().ok()
}

/// 通过同目录临时文件与原子重命名，将 `contents` 安全写入 `target`。
pub fn write_atomic_file(target: &Path, contents: &[u8], restrict_permissions: bool) -> CliResult<()> {
    if let Some(parent) = target.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|err| {
            CliError::invalid_arg(format!(
                "创建目录 '{}' 失败：{err}",
                parent.display()
            ))
        })?;
    }

    let file_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("larkport");
    let unique = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{file_name}.{}.{unique}.tmp", std::process::id());
    let tmp_path = match target.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    };

    let write_res = (|| -> std::io::Result<()> {
        let mut file = fs::File::create(&tmp_path)?;
        #[cfg(unix)]
        if restrict_permissions {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        #[cfg(not(unix))]
        let _ = restrict_permissions;
        file.write_all(contents)?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(CliError::invalid_arg(format!(
            "写入临时文件 '{}' 失败：{err}",
            tmp_path.display()
        )));
    }

    if let Err(err) = fs::rename(&tmp_path, target) {
        let _ = fs::remove_file(&tmp_path);
        return Err(CliError::invalid_arg(format!(
            "持久化文件 '{}' 失败：{err}",
            target.display()
        )));
    }

    Ok(())
}

/// 从磁盘加载 [`CliConfig`]；若文件不存在则返回空的默认配置。
pub fn load_cli_config(path: &Path) -> CliResult<CliConfig> {
    CliConfig::from_file_or_default(path).map_err(CliError::from)
}

/// 原子保存 [`CliConfig`]，并在 Unix 平台上限制为仅当前用户可读写（`0600`）。
pub fn save_cli_config(path: &Path, cfg: &CliConfig) -> CliResult<()> {
    let serialized = cfg.to_toml_string().map_err(CliError::from)?;
    write_atomic_file(path, serialized.as_bytes(), true)
}

/// 对敏感 API 令牌进行脱敏展示，除非显式传入 `--reveal`。
#[must_use]
pub fn redact_token(token: &str) -> String {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let chars: Vec<char> = trimmed.chars().collect();
    if chars.len() >= 12 {
        let prefix: String = chars[..4].iter().collect();
        let suffix: String = chars[chars.len() - 4..].iter().collect();
        format!("{prefix}...{suffix}")
    } else {
        "****".to_owned()
    }
}

/// 用于 `larkport config show` / `set` / `init` 输出的 [`CliProfile`] 脱敏视图。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProfileView {
    pub url: String,
    pub token: String,
    pub token_configured: bool,
    pub default_account: Option<String>,
    pub timeout_sec: u64,
}

impl ProfileView {
    #[must_use]
    pub fn from_profile(profile: &CliProfile, reveal: bool) -> Self {
        let token_configured = !profile.token.trim().is_empty();
        let token = if reveal {
            profile.token.clone()
        } else {
            redact_token(&profile.token)
        };
        Self {
            url: profile.url.clone(),
            token,
            token_configured,
            default_account: profile.default_account.clone(),
            timeout_sec: profile.timeout_sec,
        }
    }
}

/// `larkport config show` 的结构化输出。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigShowOutput {
    pub config_path: String,
    pub exists: bool,
    pub default_profile: Option<String>,
    pub profiles: BTreeMap<String, ProfileView>,
}

/// `larkport config init` 与 `config set` 的结构化输出。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigMutationOutput {
    pub config_path: String,
    pub profile: String,
    pub default_profile: Option<String>,
    pub settings: ProfileView,
}

/// `larkport config use` 的结构化输出。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigUseOutput {
    pub config_path: String,
    pub default_profile: String,
}

/// `config init` 与 `config set` 的更新参数。
#[derive(Debug, Clone, Default)]
pub struct ConfigUpdateParams {
    pub profile: Option<String>,
    pub url: Option<String>,
    pub token: Option<String>,
    pub account: Option<String>,
    pub timeout_sec: Option<u64>,
    pub set_default: bool,
    pub force: bool,
}

/// 初始化一个新的 CLI 配置文件。
pub fn config_init(path: &Path, params: ConfigUpdateParams) -> CliResult<ConfigMutationOutput> {
    if path.exists() && !params.force {
        return Err(CliError::invalid_arg(format!(
            "配置文件 '{}' 已存在；请传入 --force 覆盖，或改用 'larkport config set'",
            path.display()
        )));
    }

    let profile_name = params
        .profile
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_PROFILE_NAME)
        .to_owned();

    let url = params
        .url
        .as_deref()
        .map(str::trim)
        .unwrap_or_default()
        .trim_end_matches('/')
        .to_owned();
    let token = params
        .token
        .as_deref()
        .map(str::trim)
        .unwrap_or_default()
        .to_owned();
    let default_account = params
        .account
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let timeout_sec = params.timeout_sec.unwrap_or(DEFAULT_TIMEOUT_SEC);
    if timeout_sec == 0 {
        return Err(CliError::invalid_arg("--timeout 必须大于 0"));
    }

    let profile = CliProfile {
        url,
        token,
        default_account,
        timeout_sec,
    };

    let mut cfg = CliConfig {
        default_profile: Some(profile_name.clone()),
        profiles: BTreeMap::new(),
    };
    cfg.profiles.insert(profile_name.clone(), profile.clone());
    save_cli_config(path, &cfg)?;

    Ok(ConfigMutationOutput {
        config_path: path.display().to_string(),
        profile: profile_name,
        default_profile: cfg.default_profile,
        settings: ProfileView::from_profile(&profile, false),
    })
}

/// 更新（或创建）`config.toml` 中的指定配置方案。
pub fn config_set<F>(
    path: &Path,
    params: ConfigUpdateParams,
    env_get: F,
) -> CliResult<ConfigMutationOutput>
where
    F: Fn(&str) -> Option<String>,
{
    let mut cfg = load_cli_config(path)?;

    let env_profile = env_get(larkport_types::ENV_LARKPORT_PROFILE)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    let profile_name = params
        .profile
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or(env_profile)
        .or_else(|| cfg.default_profile.clone())
        .unwrap_or_else(|| DEFAULT_PROFILE_NAME.to_owned());

    let mut profile = cfg
        .profiles
        .get(&profile_name)
        .cloned()
        .unwrap_or_else(|| CliProfile {
            url: String::new(),
            token: String::new(),
            default_account: None,
            timeout_sec: DEFAULT_TIMEOUT_SEC,
        });

    if let Some(url) = params.url {
        let normalized = url.trim().trim_end_matches('/').to_owned();
        if normalized.is_empty() {
            return Err(CliError::invalid_arg("--url 不能为空"));
        }
        profile.url = normalized;
    }
    if let Some(token) = params.token {
        let normalized = token.trim().to_owned();
        if normalized.is_empty() {
            return Err(CliError::invalid_arg("--token 不能为空"));
        }
        profile.token = normalized;
    }
    if let Some(account) = params.account {
        let normalized = account.trim().to_owned();
        profile.default_account = if normalized.is_empty() {
            None
        } else {
            Some(normalized)
        };
    }
    if let Some(timeout) = params.timeout_sec {
        if timeout == 0 {
            return Err(CliError::invalid_arg("--timeout 必须大于 0"));
        }
        profile.timeout_sec = timeout;
    }

    if cfg.default_profile.is_none() || params.set_default {
        cfg.default_profile = Some(profile_name.clone());
    }

    cfg.profiles.insert(profile_name.clone(), profile.clone());
    save_cli_config(path, &cfg)?;

    Ok(ConfigMutationOutput {
        config_path: path.display().to_string(),
        profile: profile_name,
        default_profile: cfg.default_profile,
        settings: ProfileView::from_profile(&profile, false),
    })
}

/// 切换 `config.toml` 中当前生效的 `default_profile`。
pub fn config_use(path: &Path, profile_name: &str) -> CliResult<ConfigUseOutput> {
    let trimmed = profile_name.trim();
    if trimmed.is_empty() {
        return Err(CliError::invalid_arg("配置方案名称不能为空"));
    }

    let mut cfg = load_cli_config(path)?;
    if !cfg.profiles.contains_key(trimmed) {
        return Err(CliError::invalid_arg(format!(
            "配置方案 '{trimmed}' 在 '{}' 中不存在",
            path.display()
        )));
    }

    cfg.default_profile = Some(trimmed.to_owned());
    save_cli_config(path, &cfg)?;

    Ok(ConfigUseOutput {
        config_path: path.display().to_string(),
        default_profile: trimmed.to_owned(),
    })
}

/// 构建 CLI 配置的脱敏（或明文）展示视图。
pub fn config_show(
    path: &Path,
    profile_filter: Option<&str>,
    reveal: bool,
) -> CliResult<ConfigShowOutput> {
    let exists = path.exists();
    let cfg = load_cli_config(path)?;

    let mut profiles = BTreeMap::new();
    if let Some(name) = profile_filter.map(str::trim).filter(|s| !s.is_empty()) {
        let profile = cfg.profiles.get(name).ok_or_else(|| {
            CliError::invalid_arg(format!(
                "在 '{}' 中未找到配置方案 '{name}'",
                path.display()
            ))
        })?;
        profiles.insert(name.to_owned(), ProfileView::from_profile(profile, reveal));
    } else {
        for (name, profile) in &cfg.profiles {
            profiles.insert(name.clone(), ProfileView::from_profile(profile, reveal));
        }
    }

    Ok(ConfigShowOutput {
        config_path: path.display().to_string(),
        exists,
        default_profile: cfg.default_profile,
        profiles,
    })
}

/// 按优先级解析最终生效的连接参数：
/// 命令行参数 > 环境变量（`LARKPORT_PROFILE`、`LARKPORT_URL`、`LARKPORT_TOKEN`、`LARKPORT_ACCOUNT`）> 当前配置方案。
pub fn resolve_connection<F>(
    config_path: &Path,
    overrides: &CliOverrides,
    require_token: bool,
    env_get: F,
) -> CliResult<ResolvedCliProfile>
where
    F: Fn(&str) -> Option<String>,
{
    resolve_connection_optional(Some(config_path), overrides, require_token, env_get)
}

/// [`resolve_connection`] 的宽容变体：当连接参数已通过命令行或环境变量提供时，
/// 允许系统配置目录不可用（`config_path == None`）。
pub fn resolve_connection_optional<F>(
    config_path: Option<&Path>,
    overrides: &CliOverrides,
    require_token: bool,
    env_get: F,
) -> CliResult<ResolvedCliProfile>
where
    F: Fn(&str) -> Option<String>,
{
    let cfg = match config_path {
        Some(path) => load_cli_config(path)?,
        None => CliConfig::default(),
    };
    let resolved = cfg.resolve_with(overrides, env_get).map_err(CliError::from)?;

    if require_token && resolved.token.trim().is_empty() {
        return Err(CliError::invalid_arg(
            "缺少 API 令牌：请传入 --token、设置环境变量 LARKPORT_TOKEN，或执行 'larkport config set --token <token>'",
        ));
    }

    Ok(resolved)
}

/// 为接口路径或请求体需要明确账号的命令解析目标 `account_id`。
#[must_use]
pub fn resolve_account_or_default(resolved: &ResolvedCliProfile) -> String {
    resolved
        .account
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_connection_optional_succeeds_without_config_dir_when_url_flag_provided() {
        let overrides = CliOverrides {
            url: Some("http://127.0.0.1:8787".to_owned()),
            ..CliOverrides::default()
        };
        let resolved = resolve_connection_optional(None, &overrides, false, |_| None)
            .expect("在无配置目录时，显式传入 --url 执行 health 也应成功");
        assert_eq!(resolved.url, "http://127.0.0.1:8787");
        assert!(resolved.token.is_empty());
    }

    #[test]
    fn resolve_connection_optional_succeeds_with_env_when_config_dir_unavailable() {
        let overrides = CliOverrides::default();
        let resolved = resolve_connection_optional(None, &overrides, true, |k| match k {
            larkport_types::ENV_LARKPORT_URL => Some("http://127.0.0.1:8787".to_owned()),
            larkport_types::ENV_LARKPORT_TOKEN => Some("lp_secret".to_owned()),
            _ => None,
        })
        .expect("在无配置目录时，仅依赖环境变量调用也应成功");
        assert_eq!(resolved.url, "http://127.0.0.1:8787");
        assert_eq!(resolved.token, "lp_secret");
    }
}
