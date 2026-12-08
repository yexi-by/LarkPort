pub mod cli;
pub mod client;
pub mod commands;
pub mod config_store;
pub mod error;
pub mod output;
pub mod qr;
pub mod serve_wiring;
pub mod sse;

use std::ffi::OsString;

use clap::Parser;
use clap::error::ErrorKind;

use crate::cli::Cli;
use crate::commands::{CliContext, execute};
use crate::error::{CliError, exit_code};
use crate::output::CliIo;

/// 使用当前进程参数、环境变量和标准输入输出运行 LarkPort CLI。
///
/// 返回标准化进程退出码（`0`、`1`、`2`、`3`、`4` 或 `5`）。
pub async fn run_from_env() -> i32 {
    let mut io = CliIo::stdio();
    let ctx = CliContext::from_process_env();
    run_with_args(std::env::args_os(), &mut io, &ctx).await
}

/// 使用显式参数列表、可注入 I/O 与运行上下文运行 LarkPort CLI。
///
/// 严格保证 `--json` 模式下的标准输出与标准错误分离，并返回规范退出码。
pub async fn run_with_args<I, T>(args: I, io: &mut CliIo, ctx: &CliContext) -> i32
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let raw_args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    let json_requested = raw_args.iter().any(|a| a == "--json");

    let parsed = match Cli::try_parse_from(&raw_args) {
        Ok(cli) => cli,
        Err(err) => {
            if matches!(
                err.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) {
                let _ = write!(io.stdout, "{err}");
                let _ = io.stdout.flush();
                return exit_code::SUCCESS;
            }

            let cli_err = CliError::from_clap(err);
            io.write_error(&cli_err, json_requested);
            return cli_err.exit_code;
        }
    };

    let json_mode = parsed.json;
    match execute(parsed, io, ctx).await {
        Ok(()) => exit_code::SUCCESS,
        Err(err) => {
            if err.exit_code != exit_code::SUCCESS {
                io.write_error(&err, json_mode);
            }
            err.exit_code
        }
    }
}
