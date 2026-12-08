use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let code = larkport_cli::run_from_env().await;
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}
