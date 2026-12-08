use qrcode::QrCode;
use qrcode::render::unicode::Dense1x2;

use crate::error::{CliError, CliResult};

/// 将 `content` 渲染为适合终端展示的紧凑 UTF-8 半块字符二维码。
///
/// 调用方必须仅将渲染结果输出至 `stderr`，以确保 `--json` 模式下 `stdout`
/// 始终为合法的 JSON / NDJSON。
pub fn render_qr_terminal(content: &str) -> CliResult<String> {
    if content.trim().is_empty() {
        return Err(CliError::business(
            "UPSTREAM_ERROR",
            "服务端返回的二维码内容为空",
            false,
        ));
    }

    let code = QrCode::new(content.as_bytes()).map_err(|err| {
        CliError::business(
            "INTERNAL_ERROR",
            format!("二维码编码失败：{err}"),
            false,
        )
    })?;

    let rendered = code
        .render::<Dense1x2>()
        .dark_color(Dense1x2::Light)
        .light_color(Dense1x2::Dark)
        .quiet_zone(true)
        .build();

    Ok(rendered)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_half_block_unicode_qr() {
        let payload = r#"{"qrlogin":{"token":"tok_demo_1234567890"}}"#;
        let qr = render_qr_terminal(payload).expect("二维码应成功渲染");
        assert!(qr.lines().count() >= 10);
        assert!(qr.chars().any(|c| matches!(c, '█' | '▀' | '▄')));
    }

    #[test]
    fn rejects_empty_qr_payload() {
        let err = render_qr_terminal("   ").expect_err("空白二维码内容应返回错误");
        assert_eq!(err.exit_code, crate::error::exit_code::BUSINESS_OR_UPSTREAM);
    }
}
