use std::path::Path;

use larkport_types::ServerConfig;
use tracing_subscriber::EnvFilter;

use crate::error::{CliError, CliResult};

/// 已完成校验的 `larkport serve` 运行时启动配置。
#[derive(Debug, Clone)]
pub struct ValidatedServerBoot {
    pub config: ServerConfig,
    pub auth_token_configured: bool,
    pub master_key_configured: bool,
}

/// 加载并校验 `server.toml`，同时解析必需的单一 Bearer 鉴权令牌
/// （`LARKPORT_TOKEN` / `server.auth_token`）以及可选的 32 字节十六进制主密钥。
pub fn load_and_validate_server_config<F>(
    config_path: &Path,
    env_get: F,
) -> CliResult<ValidatedServerBoot>
where
    F: Fn(&str) -> Option<String>,
{
    let config = ServerConfig::from_file(config_path).map_err(CliError::from)?;
    let _auth_token = config
        .resolve_auth_token_with(&env_get)
        .map_err(CliError::from)?;
    let master_key = config
        .resolve_master_key_with(&env_get)
        .map_err(CliError::from)?;

    Ok(ValidatedServerBoot {
        config,
        auth_token_configured: true,
        master_key_configured: master_key.is_some(),
    })
}

/// 初始化结构化日志并严格输出到 `stderr`，避免污染 `stdout`。
pub fn init_server_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

/// `larkport serve --config <path>` 的服务端启动入口。
pub async fn run(config_path: &Path) -> CliResult<()> {
    init_server_tracing();
    let boot = load_and_validate_server_config(config_path, |name| std::env::var(name).ok())?;

    tracing::info!(
        bind = %boot.config.server.bind,
        data_dir = %boot.config.server.data_dir.display(),
        master_key_configured = boot.master_key_configured,
        "正在启动 LarkPort 服务端"
    );

    start_server_backend(boot.config).await
}

#[cfg(feature = "server-runtime")]
fn load_registry(
    config: &ServerConfig,
) -> CliResult<std::sync::Arc<larkport_proto::DynamicRegistry>> {
    let registry = match (
        config.feishu.descriptor_path.as_deref(),
        config.feishu.cmd_map_path.as_deref(),
    ) {
        (Some(desc), Some(cmd_map)) => {
            larkport_proto::DynamicRegistry::load_from_files(desc, cmd_map)
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(CliError::invalid_arg(
                "feishu.descriptor_path 与 feishu.cmd_map_path 必须同时配置或同时省略",
            ));
        }
        (None, None) => larkport_proto::DynamicRegistry::load_embedded(),
    }
    .map_err(CliError::from)?;
    Ok(std::sync::Arc::new(registry))
}

#[cfg(feature = "server-runtime")]
async fn start_server_backend(config: ServerConfig) -> CliResult<()> {
    use std::sync::Arc;

    let registry = load_registry(&config)?;
    let qr_driver = Arc::new(
        larkport_feishu::FeishuQrLoginDriver::new(&config.feishu).map_err(CliError::from)?,
    );
    let client_factory = Arc::new(
        larkport_feishu::FeishuGatewayFactory::new(config.feishu.clone(), registry)
            .map_err(CliError::from)?,
    );
    let engine = larkport_core::LarkPortCore::open(config.clone(), qr_driver, client_factory)
        .await
        .map_err(CliError::from)?;

    let serve_result = larkport_server::run_server(config, engine.clone())
        .await
        .map_err(CliError::from);
    engine.shutdown().await;
    serve_result
}

/// 使用外部注入的优雅停机信号运行完整 LarkPort 服务端（用于端到端测试）。
#[cfg(feature = "server-runtime")]
pub async fn run_with_shutdown<F>(config: ServerConfig, shutdown: F) -> CliResult<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    use std::sync::Arc;

    let registry = load_registry(&config)?;
    let qr_driver = Arc::new(
        larkport_feishu::FeishuQrLoginDriver::new(&config.feishu).map_err(CliError::from)?,
    );
    let client_factory = Arc::new(
        larkport_feishu::FeishuGatewayFactory::new(config.feishu.clone(), registry)
            .map_err(CliError::from)?,
    );
    let engine = larkport_core::LarkPortCore::open(config.clone(), qr_driver, client_factory)
        .await
        .map_err(CliError::from)?;

    let serve_result = larkport_server::run_server_with_shutdown(config, engine.clone(), shutdown)
        .await
        .map_err(CliError::from);
    engine.shutdown().await;
    serve_result
}

#[cfg(not(feature = "server-runtime"))]
async fn start_server_backend(_config: ServerConfig) -> CliResult<()> {
    Err(CliError::invalid_arg(
        "当前可执行文件未启用 server-runtime 特性；请使用默认特性重新编译后再运行 larkport serve",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn validates_server_config_and_env_token() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.toml");
        std::fs::write(
            &path,
            r#"
[server]
bind = "127.0.0.1:8787"
data_dir = "/tmp/larkport"
auth_token_env = "LARKPORT_TOKEN"
master_key_env = "LARKPORT_MASTER_KEY"
"#,
        )
        .unwrap();

        let env = HashMap::from([(
            "LARKPORT_TOKEN".to_owned(),
            "lp_test_secret_123456".to_owned(),
        )]);
        let boot = load_and_validate_server_config(&path, |k| env.get(k).cloned()).unwrap();
        assert_eq!(boot.config.server.bind, "127.0.0.1:8787");
        assert!(boot.auth_token_configured);
        assert!(!boot.master_key_configured);
    }

    #[test]
    fn rejects_missing_server_token_with_exit_2() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.toml");
        std::fs::write(&path, "[server]\nbind = \"127.0.0.1:8787\"\n").unwrap();

        let err = load_and_validate_server_config(&path, |_| None).unwrap_err();
        assert_eq!(
            err.exit_code,
            crate::error::exit_code::INVALID_ARGS_OR_CONFIG
        );
    }
}
