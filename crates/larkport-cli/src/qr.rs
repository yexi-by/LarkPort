use qrcode::QrCode;
use qrcode::render::unicode::Dense1x2;

use crate::error::{CliError, CliResult};

/// Renders `content` as a compact UTF-8 half-block QR code suitable for terminal display.
///
/// Callers must write the rendered output exclusively to `stderr` so `--json` mode `stdout`
/// remains strictly valid JSON / NDJSON.
pub fn render_qr_terminal(content: &str) -> CliResult<String> {
    if content.trim().is_empty() {
        return Err(CliError::business(
            "UPSTREAM_ERROR",
            "server returned empty QR code payload",
            false,
        ));
    }

    let code = QrCode::new(content.as_bytes()).map_err(|err| {
        CliError::business(
            "INTERNAL_ERROR",
            format!("failed to encode QR code: {err}"),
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
        let qr = render_qr_terminal(payload).expect("qr should render");
        assert!(qr.lines().count() >= 10);
        assert!(qr.chars().any(|c| matches!(c, '█' | '▀' | '▄')));
    }

    #[test]
    fn rejects_empty_qr_payload() {
        let err = render_qr_terminal("   ").expect_err("empty content must fail");
        assert_eq!(err.exit_code, crate::error::exit_code::BUSINESS_OR_UPSTREAM);
    }
}
