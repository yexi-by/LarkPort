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

/// Runs the LarkPort CLI using process arguments, environment variables, and stdio.
///
/// Returns the standardized process exit code (`0`, `1`, `2`, `3`, `4`, or `5`).
pub async fn run_from_env() -> i32 {
    let mut io = CliIo::stdio();
    let ctx = CliContext::from_process_env();
    run_with_args(std::env::args_os(), &mut io, &ctx).await
}

/// Runs the LarkPort CLI with explicit argument vector, injectable I/O, and context.
///
/// Guarantees strict `--json` stream separation and returns the canonical exit code.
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
