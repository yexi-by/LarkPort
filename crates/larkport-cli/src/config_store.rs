use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use larkport_types::{CliConfig, CliOverrides, CliProfile, ResolvedCliProfile};
use serde::Serialize;

use crate::error::{CliError, CliResult};

/// Optional environment variable overriding the CLI `config.toml` file path.
pub const ENV_LARKPORT_CONFIG: &str = "LARKPORT_CONFIG";

const DEFAULT_PROFILE_NAME: &str = "default";
const DEFAULT_TIMEOUT_SEC: u64 = 30;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Resolves the platform-standard path to `config.toml`:
/// `<dirs::config_dir()>/larkport/config.toml`.
pub fn default_config_path() -> CliResult<PathBuf> {
    let base = dirs::config_dir().ok_or_else(|| {
        CliError::invalid_arg(
            "unable to determine platform config directory; pass --cli-config or set LARKPORT_CONFIG",
        )
    })?;
    Ok(base.join("larkport").join("config.toml"))
}

/// Resolves the effective `config.toml` path from explicit flag, env lookup, or platform default.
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

/// Resolves an optional `config.toml` path, returning `None` when neither an explicit flag nor
/// `LARKPORT_CONFIG` is set and the platform config directory is unavailable (e.g. stripped-env
/// container healthchecks without `HOME`).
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

/// Atomically writes `contents` to `target` using a sibling temporary file and rename.
pub fn write_atomic_file(target: &Path, contents: &[u8], restrict_permissions: bool) -> CliResult<()> {
    if let Some(parent) = target.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|err| {
            CliError::invalid_arg(format!(
                "failed to create directory '{}': {err}",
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
            "failed to write temporary file '{}': {err}",
            tmp_path.display()
        )));
    }

    if let Err(err) = fs::rename(&tmp_path, target) {
        let _ = fs::remove_file(&tmp_path);
        return Err(CliError::invalid_arg(format!(
            "failed to persist '{}': {err}",
            target.display()
        )));
    }

    Ok(())
}

/// Loads [`CliConfig`] from disk, returning an empty default config if missing.
pub fn load_cli_config(path: &Path) -> CliResult<CliConfig> {
    CliConfig::from_file_or_default(path).map_err(CliError::from)
}

/// Saves [`CliConfig`] atomically with restricted file permissions on Unix.
pub fn save_cli_config(path: &Path, cfg: &CliConfig) -> CliResult<()> {
    let serialized = cfg.to_toml_string().map_err(CliError::from)?;
    write_atomic_file(path, serialized.as_bytes(), true)
}

/// Redacts a secret API token for display unless `--reveal` is explicitly requested.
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

/// Redacted view of a [`CliProfile`] for `larkport config show` / `set` / `init`.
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

/// Structured output for `larkport config show`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigShowOutput {
    pub config_path: String,
    pub exists: bool,
    pub default_profile: Option<String>,
    pub profiles: BTreeMap<String, ProfileView>,
}

/// Structured output for `larkport config init` / `set`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigMutationOutput {
    pub config_path: String,
    pub profile: String,
    pub default_profile: Option<String>,
    pub settings: ProfileView,
}

/// Structured output for `larkport config use`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigUseOutput {
    pub config_path: String,
    pub default_profile: String,
}

/// Parameters for `config init` and `config set`.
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

/// Initializes a new CLI config file.
pub fn config_init(path: &Path, params: ConfigUpdateParams) -> CliResult<ConfigMutationOutput> {
    if path.exists() && !params.force {
        return Err(CliError::invalid_arg(format!(
            "config file '{}' already exists; pass --force to overwrite or use 'larkport config set'",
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
        return Err(CliError::invalid_arg("--timeout must be greater than 0"));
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

/// Updates (or creates) a profile in `config.toml`.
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
            return Err(CliError::invalid_arg("--url must not be empty"));
        }
        profile.url = normalized;
    }
    if let Some(token) = params.token {
        let normalized = token.trim().to_owned();
        if normalized.is_empty() {
            return Err(CliError::invalid_arg("--token must not be empty"));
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
            return Err(CliError::invalid_arg("--timeout must be greater than 0"));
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

/// Switches the active `default_profile` in `config.toml`.
pub fn config_use(path: &Path, profile_name: &str) -> CliResult<ConfigUseOutput> {
    let trimmed = profile_name.trim();
    if trimmed.is_empty() {
        return Err(CliError::invalid_arg("profile name must not be empty"));
    }

    let mut cfg = load_cli_config(path)?;
    if !cfg.profiles.contains_key(trimmed) {
        return Err(CliError::invalid_arg(format!(
            "profile '{trimmed}' does not exist in '{}'",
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

/// Builds a redacted (or revealed) view of the CLI configuration.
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
                "profile '{name}' not found in '{}'",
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

/// Resolves effective connection settings with precedence:
/// CLI flags > env vars (`LARKPORT_PROFILE`, `LARKPORT_URL`, `LARKPORT_TOKEN`, `LARKPORT_ACCOUNT`) > active profile.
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

/// Variant of [`resolve_connection`] that tolerates an unavailable platform config directory
/// (`config_path == None`) when connection settings are supplied via CLI flags or env vars.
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
            "missing API token: pass --token, set LARKPORT_TOKEN, or run 'larkport config set --token <token>'",
        ));
    }

    Ok(resolved)
}

/// Resolves the target `account_id` for commands that require one in the API path/body.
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
            .expect("health with explicit --url must work without config dir");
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
        .expect("env-only invocation must work without config dir");
        assert_eq!(resolved.url, "http://127.0.0.1:8787");
        assert_eq!(resolved.token, "lp_secret");
    }
}
