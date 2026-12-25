//! 内嵌 Web 中后台静态资产服务与 SPA 路由回退。

use axum::body::Body;
use axum::extract::Request;
use axum::http::header::{
    CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, HeaderName, REFERRER_POLICY,
    X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};

include!(concat!(env!("OUT_DIR"), "/web_assets.rs"));

const MISSING_UI_HTML: &str = r#"<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>LarkPort 控制台</title>
  <style>
    body { margin: 0; font-family: system-ui, -apple-system, sans-serif; background: #090a0c; color: #f2f4f8; display: grid; place-items: center; min-height: 100vh; }
    main { max-width: 460px; padding: 32px; border: 1px solid rgba(255,255,255,.08); border-radius: 14px; background: #111317; }
    h1 { margin: 0 0 10px; font-size: 18px; font-weight: 600; }
    p { margin: 0; line-height: 1.65; color: #9aa3b2; font-size: 14px; }
    code { display: inline-block; margin-top: 12px; padding: 6px 10px; border-radius: 8px; background: #171a21; color: #f2f4f8; font-size: 13px; }
  </style>
</head>
<body>
  <main>
    <h1>LarkPort 服务端已运行</h1>
    <p>当前二进制未内嵌 Web 控制台构建产物。请先在仓库中构建前端后再重新编译服务端：</p>
    <code>pnpm --dir web build &amp;&amp; cargo build --release --bin larkport</code>
  </main>
</body>
</html>"#;

/// 当前编译产物是否已内嵌完整的 Web 控制台静态资源。
#[must_use]
pub fn is_embedded() -> bool {
    find_asset("index.html").is_some()
}

fn find_asset(path: &str) -> Option<&'static EmbeddedAsset> {
    EMBEDDED_ASSETS
        .binary_search_by(|asset| asset.path.cmp(path))
        .ok()
        .map(|idx| &EMBEDDED_ASSETS[idx])
}

/// 为非 `/api/*` 路径提供内嵌静态资源与 SPA `index.html` 路由回退。
pub(crate) async fn serve_web_asset(request: Request) -> Response {
    let raw_path = request.uri().path();
    if raw_path == "/api" || raw_path.starts_with("/api/") {
        return crate::error::not_found_handler().await;
    }

    let method = request.method().clone();
    if method != Method::GET && method != Method::HEAD {
        return with_security_headers(
            (StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed").into_response(),
        );
    }

    let trimmed = raw_path.trim_start_matches('/');
    if trimmed.split('/').any(|seg| seg == "..") {
        return with_security_headers((StatusCode::BAD_REQUEST, "Invalid Path").into_response());
    }

    let Some(index_asset) = find_asset("index.html") else {
        let mut resp = Response::new(if method == Method::HEAD {
            Body::empty()
        } else {
            Body::from(MISSING_UI_HTML)
        });
        *resp.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        insert_header(&mut resp, CONTENT_TYPE, "text/html; charset=utf-8");
        insert_header(&mut resp, CACHE_CONTROL, "no-store");
        if let Ok(len) = HeaderValue::from_str(&MISSING_UI_HTML.len().to_string()) {
            resp.headers_mut().insert(CONTENT_LENGTH, len);
        }
        return with_security_headers(resp);
    };

    let lookup_key = if trimmed.is_empty() {
        "index.html"
    } else {
        trimmed
    };

    if let Some(asset) = find_asset(lookup_key) {
        return build_asset_response(asset, method == Method::HEAD);
    }

    // 带明确扩展名的静态文件缺失时直接返回 404，避免对 .js/.css 返回 HTML 触发 MIME 错误。
    let last_segment = trimmed.rsplit('/').next().unwrap_or("");
    if last_segment.contains('.') {
        return with_security_headers((StatusCode::NOT_FOUND, "Not Found").into_response());
    }

    // SPA 前端路由回退至 index.html。
    build_asset_response(index_asset, method == Method::HEAD)
}

fn build_asset_response(asset: &'static EmbeddedAsset, head_only: bool) -> Response {
    let mut resp = Response::new(if head_only {
        Body::empty()
    } else {
        Body::from(asset.bytes)
    });
    *resp.status_mut() = StatusCode::OK;
    insert_header(&mut resp, CONTENT_TYPE, asset.content_type);
    if let Ok(len) = HeaderValue::from_str(&asset.bytes.len().to_string()) {
        resp.headers_mut().insert(CONTENT_LENGTH, len);
    }

    let cache_control = if asset.immutable {
        "public, max-age=31536000, immutable"
    } else if asset.path == "index.html" {
        "no-cache"
    } else {
        "public, max-age=3600"
    };
    insert_header(&mut resp, CACHE_CONTROL, cache_control);

    with_security_headers(resp)
}

fn with_security_headers(mut response: Response) -> Response {
    insert_header(&mut response, X_CONTENT_TYPE_OPTIONS, "nosniff");
    insert_header(&mut response, X_FRAME_OPTIONS, "DENY");
    insert_header(&mut response, REFERRER_POLICY, "same-origin");
    response
}

fn insert_header(response: &mut Response, name: HeaderName, value: &'static str) {
    response
        .headers_mut()
        .insert(name, HeaderValue::from_static(value));
}
