use bytes::{Bytes, BytesMut};
use futures::StreamExt as _;
use larkport_types::{
    AccountCredentials, LarkPortError, MediaDownloadData, MediaUploadKind, MediaUploadResponse,
    Result,
};
use reqwest::StatusCode;
use reqwest::header::{CONTENT_DISPOSITION, CONTENT_TYPE, COOKIE, ORIGIN, REFERER};

use crate::endpoints::EndpointOverrides;

/// 三阶段 CRC32 文件上传的默认分片大小（4 MiB）。
pub const DEFAULT_UPLOAD_CHUNK_SIZE: usize = 4 * 1024 * 1024;

/// 媒体上传与下载共用的账号传输上下文。
pub(crate) struct MediaContext<'a> {
    pub client: &'a reqwest::Client,
    pub endpoints: &'a EndpointOverrides,
    pub credentials: &'a AccountCredentials,
    pub account_id: &'a str,
    pub default_chunk_size: usize,
}

/// 向飞书 / Lark 文件服务上传图片或文件。
///
/// - [`MediaUploadKind::Image`]：携带 CRC32 请求头以 multipart 方式上传至 `/im/image/upload`。
/// - [`MediaUploadKind::File`]：三阶段 CRC32 分片上传
///   （`/upload/create` -> `/upload/part`（`crc32fast` 校验）-> `/upload/complete`）。
pub(crate) async fn upload_media(
    ctx: &MediaContext<'_>,
    kind: MediaUploadKind,
    filename: &str,
    mime: &str,
    data: Bytes,
) -> Result<MediaUploadResponse> {
    let filename = filename.trim();
    if filename.is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "上传文件名不能为空".to_owned(),
        ));
    }
    let effective_mime = if mime.trim().is_empty() {
        match kind {
            MediaUploadKind::Image => "image/png",
            MediaUploadKind::File => "application/octet-stream",
        }
    } else {
        mime.trim()
    };

    match kind {
        MediaUploadKind::Image => upload_image(ctx, filename, effective_mime, data).await,
        MediaUploadKind::File => upload_file_chunked(ctx, filename, effective_mime, data).await,
    }
}

async fn upload_image(
    ctx: &MediaContext<'_>,
    filename: &str,
    mime: &str,
    data: Bytes,
) -> Result<MediaUploadResponse> {
    let size = data.len() as u64;
    let total_crc32 = crc32fast::hash(&data);

    let part = reqwest::multipart::Part::bytes(data.to_vec())
        .file_name(filename.to_owned())
        .mime_str(mime)
        .map_err(|err| LarkPortError::InvalidArgument(format!("图片 MIME 类型 '{mime}' 无效：{err}")))?;

    let form = reqwest::multipart::Form::new()
        .text("file_name", filename.to_owned())
        .text("crc32", total_crc32.to_string())
        .part("image", part);

    let mut req = ctx
        .client
        .post(ctx.endpoints.image_upload_url())
        .header(COOKIE, ctx.credentials.cookie_header())
        .header(ORIGIN, &ctx.endpoints.web_origin)
        .header(
            REFERER,
            format!("{}/", ctx.endpoints.web_origin.trim_end_matches('/')),
        )
        .header("x-crc32", total_crc32.to_string())
        .multipart(form);

    if let Some(csrf) = &ctx.credentials.csrf_token
        && !csrf.is_empty()
    {
        req = req.header("x-csrf-token", csrf);
    }

    let resp = req.send().await.map_err(|err| LarkPortError::Upstream {
        message: format!("图片上传网络传输错误：{err}"),
        retryable: true,
    })?;
    check_media_http_status(resp.status(), ctx.account_id, "图片上传")?;

    let json: serde_json::Value = resp.json().await.map_err(|err| LarkPortError::Upstream {
        message: format!("图片上传返回的 JSON 无效：{err}"),
        retryable: false,
    })?;

    let media_key = extract_key(
        &json,
        &[
            "/data/image_key",
            "/data/media_key",
            "/data/key",
            "/image_key",
            "/media_key",
            "/key",
        ],
    )
    .ok_or_else(|| LarkPortError::Upstream {
        message: "图片上传响应缺少 image_key".to_owned(),
        retryable: false,
    })?;

    Ok(MediaUploadResponse {
        media_key,
        filename: filename.to_owned(),
        size,
        mime: mime.to_owned(),
    })
}

async fn upload_file_chunked(
    ctx: &MediaContext<'_>,
    filename: &str,
    mime: &str,
    data: Bytes,
) -> Result<MediaUploadResponse> {
    let default_chunk_size = ctx.default_chunk_size.max(1);
    let total_size = data.len();
    let total_crc32 = crc32fast::hash(&data);
    let cookie_header = ctx.credentials.cookie_header();
    let referer = format!("{}/", ctx.endpoints.web_origin.trim_end_matches('/'));

    // 步骤 1：POST /upload/create
    let mut create_req = ctx
        .client
        .post(ctx.endpoints.upload_create_url())
        .header(COOKIE, &cookie_header)
        .header(ORIGIN, &ctx.endpoints.web_origin)
        .header(REFERER, &referer)
        .json(&serde_json::json!({
            "file_name": filename,
            "file_size": total_size,
            "mime": mime,
            "crc32": total_crc32,
            "chunk_size": default_chunk_size,
        }));
    if let Some(csrf) = &ctx.credentials.csrf_token
        && !csrf.is_empty()
    {
        create_req = create_req.header("x-csrf-token", csrf);
    }

    let create_resp = create_req.send().await.map_err(|err| LarkPortError::Upstream {
        message: format!("upload/create 网络传输错误：{err}"),
        retryable: true,
    })?;
    check_media_http_status(create_resp.status(), ctx.account_id, "upload/create")?;

    let create_json: serde_json::Value =
        create_resp.json().await.map_err(|err| LarkPortError::Upstream {
            message: format!("upload/create 返回的 JSON 无效：{err}"),
            retryable: false,
        })?;

    let upload_id = extract_key(
        &create_json,
        &["/data/upload_id", "/upload_id", "/data/id", "/id"],
    )
    .ok_or_else(|| LarkPortError::Upstream {
        message: "upload/create 响应缺少 upload_id".to_owned(),
        retryable: false,
    })?;

    let chunk_size = create_json
        .pointer("/data/chunk_size")
        .or_else(|| create_json.get("chunk_size"))
        .and_then(serde_json::Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
        .unwrap_or(default_chunk_size);

    // 步骤 2：逐片 POST /upload/part 并进行 CRC32 校验
    let mut parts_manifest = Vec::new();
    let mut offset = 0usize;
    let mut part_number = 1usize;

    loop {
        let end = (offset + chunk_size).min(total_size);
        let chunk = data.slice(offset..end);
        let part_crc32 = crc32fast::hash(&chunk);

        let mut part_req = ctx
            .client
            .post(ctx.endpoints.upload_part_url())
            .query(&[
                ("upload_id", upload_id.as_str()),
                ("part_number", &part_number.to_string()),
                ("crc32", &part_crc32.to_string()),
            ])
            .header(CONTENT_TYPE, "application/octet-stream")
            .header(COOKIE, &cookie_header)
            .header(ORIGIN, &ctx.endpoints.web_origin)
            .header(REFERER, &referer)
            .header("x-upload-id", &upload_id)
            .header("x-part-number", part_number.to_string())
            .header("x-crc32", part_crc32.to_string())
            .body(chunk);

        if let Some(csrf) = &ctx.credentials.csrf_token
            && !csrf.is_empty()
        {
            part_req = part_req.header("x-csrf-token", csrf);
        }

        let part_resp = part_req.send().await.map_err(|err| LarkPortError::Upstream {
            message: format!("upload/part 分片 #{part_number} 网络传输错误：{err}"),
            retryable: true,
        })?;
        check_media_http_status(part_resp.status(), ctx.account_id, "upload/part")?;

        let part_body = part_resp.text().await.unwrap_or_default();
        if !part_body.trim().is_empty()
            && let Ok(part_json) = serde_json::from_str::<serde_json::Value>(&part_body)
            && let Some(server_crc) = part_json
                .pointer("/data/crc32")
                .or_else(|| part_json.get("crc32"))
                .and_then(serde_json::Value::as_u64)
            && server_crc != u64::from(part_crc32)
        {
            return Err(LarkPortError::Upstream {
                message: format!(
                    "upload/part 分片 #{part_number} CRC32 校验不一致：本地={part_crc32}，服务端={server_crc}"
                ),
                retryable: true,
            });
        }

        parts_manifest.push(serde_json::json!({
            "part_number": part_number,
            "size": end - offset,
            "crc32": part_crc32,
        }));

        offset = end;
        part_number += 1;
        if offset >= total_size {
            break;
        }
    }

    // 步骤 3：POST /upload/complete
    let mut complete_req = ctx
        .client
        .post(ctx.endpoints.upload_complete_url())
        .header(COOKIE, &cookie_header)
        .header(ORIGIN, &ctx.endpoints.web_origin)
        .header(REFERER, &referer)
        .json(&serde_json::json!({
            "upload_id": upload_id,
            "file_name": filename,
            "file_size": total_size,
            "mime": mime,
            "crc32": total_crc32,
            "parts": parts_manifest,
        }));
    if let Some(csrf) = &ctx.credentials.csrf_token
        && !csrf.is_empty()
    {
        complete_req = complete_req.header("x-csrf-token", csrf);
    }

    let complete_resp = complete_req
        .send()
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("upload/complete 网络传输错误：{err}"),
            retryable: true,
        })?;
    check_media_http_status(complete_resp.status(), ctx.account_id, "upload/complete")?;

    let complete_json: serde_json::Value =
        complete_resp.json().await.map_err(|err| LarkPortError::Upstream {
            message: format!("upload/complete 返回的 JSON 无效：{err}"),
            retryable: false,
        })?;

    let media_key = extract_key(
        &complete_json,
        &[
            "/data/file_key",
            "/data/media_key",
            "/data/key",
            "/file_key",
            "/media_key",
            "/key",
        ],
    )
    .ok_or_else(|| LarkPortError::Upstream {
        message: "upload/complete 响应缺少 file_key".to_owned(),
        retryable: false,
    })?;

    Ok(MediaUploadResponse {
        media_key,
        filename: filename.to_owned(),
        size: total_size as u64,
        mime: mime.to_owned(),
    })
}

/// 从飞书 / Lark 文件服务流式下载媒体内容（图片/文件/视频/语音）。
pub(crate) async fn download_media(
    ctx: &MediaContext<'_>,
    chat_id: &str,
    msg_id: &str,
    media_key: &str,
) -> Result<MediaDownloadData> {
    if media_key.trim().is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "media_key 不能为空".to_owned(),
        ));
    }

    let resp = ctx
        .client
        .get(ctx.endpoints.media_download_url())
        .query(&[
            ("chat_id", chat_id),
            ("msg_id", msg_id),
            ("key", media_key),
        ])
        .header(COOKIE, ctx.credentials.cookie_header())
        .header(ORIGIN, &ctx.endpoints.web_origin)
        .header(
            REFERER,
            format!("{}/", ctx.endpoints.web_origin.trim_end_matches('/')),
        )
        .send()
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("媒体下载网络传输错误：{err}"),
            retryable: true,
        })?;

    check_media_http_status(resp.status(), ctx.account_id, "媒体下载")?;

    let mime = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s).trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "application/octet-stream".to_owned());

    let filename = resp
        .headers()
        .get(CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_disposition_filename);

    let capacity = resp
        .content_length()
        .and_then(|len| usize::try_from(len).ok())
        .unwrap_or(0)
        .min(64 * 1024 * 1024);
    let mut buf = BytesMut::with_capacity(capacity);
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| LarkPortError::Upstream {
            message: format!("媒体下载流异常中断：{err}"),
            retryable: true,
        })?;
        buf.extend_from_slice(&chunk);
    }

    let bytes = buf.freeze();
    let size = bytes.len() as u64;

    Ok(MediaDownloadData {
        bytes,
        filename,
        mime,
        size,
    })
}

fn check_media_http_status(status: StatusCode, account_id: &str, op: &str) -> Result<()> {
    if status.is_success() {
        return Ok(());
    }
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(LarkPortError::AccountAuthExpired {
            account_id: account_id.to_owned(),
            reason: format!("{op}拒绝当前会话（HTTP {status}）"),
        });
    }
    if status == StatusCode::NOT_FOUND {
        return Err(LarkPortError::NotFound(format!("{op}目标资源不存在")));
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(LarkPortError::RateLimited {
            message: format!("{op}触发限流（HTTP 429）"),
            retry_after_ms: Some(3_000),
        });
    }
    Err(LarkPortError::Upstream {
        message: format!("{op}失败（HTTP {status}）"),
        retryable: status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT,
    })
}

fn extract_key(json: &serde_json::Value, pointers: &[&str]) -> Option<String> {
    for ptr in pointers {
        if let Some(s) = json
            .pointer(ptr)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_owned());
        }
    }
    None
}

fn parse_content_disposition_filename(header: &str) -> Option<String> {
    for part in header.split(';') {
        let trimmed = part.trim();
        if let Some(val) = trimmed
            .strip_prefix("filename=")
            .or_else(|| trimmed.strip_prefix("filename*="))
        {
            let cleaned = val
                .trim()
                .trim_start_matches("UTF-8''")
                .trim_start_matches("utf-8''")
                .trim_matches('"')
                .trim();
            if !cleaned.is_empty() {
                return Some(cleaned.to_owned());
            }
        }
    }
    None
}
