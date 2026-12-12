use std::collections::BTreeMap;

use bytes::{Bytes, BytesMut};
use futures::StreamExt as _;
use larkport_types::{
    AccountCredentials, LarkPortError, MediaDownloadData, MediaUploadKind, MediaUploadResponse,
    Result,
};
use reqwest::StatusCode;
use reqwest::header::{CONTENT_DISPOSITION, CONTENT_TYPE, COOKIE, ORIGIN, REFERER};

use crate::endpoints::{DEFAULT_WEB_VERSION, EndpointOverrides};

/// 分片上传默认块大小（4 MiB，与飞书 Web `uni_api/upload` 阈值一致）。
pub const DEFAULT_UPLOAD_CHUNK_SIZE: usize = 4 * 1024 * 1024;

const UNI_FILE_TYPE_FILE: u32 = 1;
const UNI_FILE_TYPE_IMAGE: u32 = 2;

/// 媒体上传与下载共用的账号传输上下文。
pub(crate) struct MediaContext<'a> {
    pub client: &'a reqwest::Client,
    pub endpoints: &'a EndpointOverrides,
    pub credentials: &'a AccountCredentials,
    pub account_id: &'a str,
    pub default_chunk_size: usize,
}

/// 向飞书 / Lark 文件服务上传图片或文件（对齐线上 `/uni_api/upload/*` 协议）。
///
/// - 小于等于单分片阈值（默认 4 MiB）：单次 `POST /uni_api/upload/file`（multipart `data` + `file`）。
/// - 大于单分片阈值：三阶段 CRC32 分片上传
///   （`/uni_api/upload/create` -> `/uni_api/upload/part` -> `/uni_api/upload/complete` 附 `part_to_crc32`）。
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

    let file_type = match kind {
        MediaUploadKind::File => UNI_FILE_TYPE_FILE,
        MediaUploadKind::Image => UNI_FILE_TYPE_IMAGE,
    };

    let chunk_limit = ctx.default_chunk_size.max(1);
    if data.len() <= chunk_limit {
        upload_single_shot(ctx, file_type, filename, effective_mime, data).await
    } else {
        upload_chunked(ctx, file_type, filename, effective_mime, data).await
    }
}

fn apply_web_file_headers(
    mut req: reqwest::RequestBuilder,
    ctx: &MediaContext<'_>,
) -> reqwest::RequestBuilder {
    let app_id = ctx
        .credentials
        .tea_app_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("161471");

    req = req
        .header(COOKIE, ctx.credentials.cookie_header())
        .header(ORIGIN, &ctx.endpoints.web_origin)
        .header(
            REFERER,
            format!("{}/", ctx.endpoints.web_origin.trim_end_matches('/')),
        )
        .header("x-source", "web")
        .header("x-web-version", DEFAULT_WEB_VERSION)
        .header("x-appid", app_id)
        .header("locale", ctx.credentials.region.default_locale());

    if let Some(csrf) = &ctx.credentials.csrf_token
        && !csrf.is_empty()
    {
        req = req.header("x-csrf-token", csrf);
    }
    req
}

async fn upload_single_shot(
    ctx: &MediaContext<'_>,
    file_type: u32,
    filename: &str,
    mime: &str,
    data: Bytes,
) -> Result<MediaUploadResponse> {
    let size = data.len() as u64;
    let total_crc32 = crc32fast::hash(&data);

    let meta_json = serde_json::json!({
        "mime": mime,
        "name": filename,
        "size": size,
        "mount_point": "im_file",
        "file_type": file_type,
    })
    .to_string();

    let file_part = reqwest::multipart::Part::bytes(data.to_vec())
        .file_name(filename.to_owned())
        .mime_str(mime)
        .map_err(|err| {
            LarkPortError::InvalidArgument(format!("媒体 MIME 类型 '{mime}' 无效：{err}"))
        })?;

    let form = reqwest::multipart::Form::new()
        .text("data", meta_json)
        .part("file", file_part);

    let req = apply_web_file_headers(ctx.client.post(ctx.endpoints.upload_file_url()), ctx)
        .header("x-crc32", total_crc32.to_string())
        .multipart(form);

    let resp = req.send().await.map_err(|err| LarkPortError::Upstream {
        message: format!("uni_api/upload/file 网络传输错误：{err}"),
        retryable: true,
    })?;
    check_media_http_status(resp.status(), ctx.account_id, "uni_api/upload/file")?;

    let json: serde_json::Value = resp.json().await.map_err(|err| LarkPortError::Upstream {
        message: format!("uni_api/upload/file 返回的 JSON 无效：{err}"),
        retryable: false,
    })?;

    let media_key = extract_upload_media_key(&json, "uni_api/upload/file")?;

    Ok(MediaUploadResponse {
        media_key,
        filename: filename.to_owned(),
        size,
        mime: mime.to_owned(),
    })
}

async fn upload_chunked(
    ctx: &MediaContext<'_>,
    file_type: u32,
    filename: &str,
    mime: &str,
    data: Bytes,
) -> Result<MediaUploadResponse> {
    let default_chunk_size = ctx.default_chunk_size.max(1);
    let total_size = data.len();

    // 步骤 1：POST /uni_api/upload/create
    let create_req =
        apply_web_file_headers(ctx.client.post(ctx.endpoints.upload_create_url()), ctx).json(
            &serde_json::json!({
                "mime": mime,
                "name": filename,
                "size": total_size,
                "mount_point": "im_file",
                "file_type": file_type,
            }),
        );

    let create_resp = create_req
        .send()
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("uni_api/upload/create 网络传输错误：{err}"),
            retryable: true,
        })?;
    check_media_http_status(
        create_resp.status(),
        ctx.account_id,
        "uni_api/upload/create",
    )?;

    let create_json: serde_json::Value =
        create_resp
            .json()
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("uni_api/upload/create 返回的 JSON 无效：{err}"),
                retryable: false,
            })?;
    check_uni_upload_json_code(&create_json, "uni_api/upload/create")?;

    let upload_id = extract_key(
        &create_json,
        &["/upload_id", "/data/upload_id", "/data/id", "/id"],
    )
    .ok_or_else(|| LarkPortError::Upstream {
        message: "uni_api/upload/create 响应缺少 upload_id".to_owned(),
        retryable: false,
    })?;

    let chunk_size = create_json
        .pointer("/chunk_size")
        .or_else(|| create_json.pointer("/data/chunk_size"))
        .and_then(serde_json::Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
        .unwrap_or(default_chunk_size);

    // 步骤 2：逐片 POST /uni_api/upload/part（multipart data + file），同时计算每片 CRC32
    let mut part_to_crc32: BTreeMap<String, u32> = BTreeMap::new();
    let mut offset = 0usize;
    let mut part_id = 1usize;

    loop {
        let end = (offset + chunk_size).min(total_size);
        let chunk = data.slice(offset..end);
        let part_crc32 = crc32fast::hash(&chunk);

        let part_meta = serde_json::json!({
            "upload_id": upload_id,
            "part": {
                "part_id": part_id,
                "offset": end,
                "size": chunk.len(),
            },
        })
        .to_string();

        let file_part = reqwest::multipart::Part::bytes(chunk.to_vec())
            .file_name(filename.to_owned())
            .mime_str("application/octet-stream")
            .map_err(|err| LarkPortError::Internal(format!("构造分片 multipart 失败：{err}")))?;

        let form = reqwest::multipart::Form::new()
            .text("data", part_meta)
            .part("file", file_part);

        let part_req =
            apply_web_file_headers(ctx.client.post(ctx.endpoints.upload_part_url()), ctx)
                .header("x-upload-id", &upload_id)
                .header("x-part-number", part_id.to_string())
                .header("x-crc32", part_crc32.to_string())
                .multipart(form);

        let part_resp = part_req
            .send()
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("uni_api/upload/part 分片 #{part_id} 网络传输错误：{err}"),
                retryable: true,
            })?;
        check_media_http_status(part_resp.status(), ctx.account_id, "uni_api/upload/part")?;

        let part_body = part_resp.text().await.unwrap_or_default();
        if !part_body.trim().is_empty()
            && let Ok(part_json) = serde_json::from_str::<serde_json::Value>(&part_body)
        {
            check_uni_upload_json_code(
                &part_json,
                &format!("uni_api/upload/part 分片 #{part_id}"),
            )?;
            if let Some(server_crc) = part_json
                .pointer("/data/crc32")
                .or_else(|| part_json.get("crc32"))
                .and_then(serde_json::Value::as_u64)
                && server_crc != u64::from(part_crc32)
            {
                return Err(LarkPortError::Upstream {
                    message: format!(
                        "uni_api/upload/part 分片 #{part_id} CRC32 校验不一致：本地={part_crc32}，服务端={server_crc}"
                    ),
                    retryable: true,
                });
            }
        }

        part_to_crc32.insert(part_id.to_string(), part_crc32);

        offset = end;
        part_id += 1;
        if offset >= total_size {
            break;
        }
    }

    // 步骤 3：POST /uni_api/upload/complete（提交 part_to_crc32 校验映射）
    let complete_req =
        apply_web_file_headers(ctx.client.post(ctx.endpoints.upload_complete_url()), ctx).json(
            &serde_json::json!({
                "mime": mime,
                "name": filename,
                "upload_id": upload_id,
                "file_type": file_type,
                "part_to_crc32": part_to_crc32,
            }),
        );

    let complete_resp = complete_req
        .send()
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("uni_api/upload/complete 网络传输错误：{err}"),
            retryable: true,
        })?;
    check_media_http_status(
        complete_resp.status(),
        ctx.account_id,
        "uni_api/upload/complete",
    )?;

    let complete_json: serde_json::Value =
        complete_resp
            .json()
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("uni_api/upload/complete 返回的 JSON 无效：{err}"),
                retryable: false,
            })?;

    let media_key = extract_upload_media_key(&complete_json, "uni_api/upload/complete")?;

    Ok(MediaUploadResponse {
        media_key,
        filename: filename.to_owned(),
        size: total_size as u64,
        mime: mime.to_owned(),
    })
}

fn check_uni_upload_json_code(json: &serde_json::Value, op: &str) -> Result<()> {
    if let Some(code) = json.get("code").and_then(serde_json::Value::as_i64)
        && code != 0
    {
        let msg = json
            .get("message")
            .or_else(|| json.get("msg"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("上传被服务端拒绝");
        return Err(LarkPortError::Upstream {
            message: format!("{op} 返回错误 code={code}：{msg}"),
            retryable: matches!(code, 1 | 2), // 1=MISSING_PART, 2=CRC32_FAIL
        });
    }
    Ok(())
}

fn extract_upload_media_key(json: &serde_json::Value, op: &str) -> Result<String> {
    check_uni_upload_json_code(json, op)?;

    extract_key(
        json,
        &[
            "/file/file_token",
            "/file/file_key",
            "/data/file_key",
            "/data/image_key",
            "/data/media_key",
            "/data/key",
            "/file_token",
            "/file_key",
            "/image_key",
            "/media_key",
            "/key",
        ],
    )
    .ok_or_else(|| LarkPortError::Upstream {
        message: format!("{op} 响应缺少 file_token / file_key"),
        retryable: false,
    })
}

/// 从飞书 / Lark 文件服务流式下载媒体内容（图片/文件/视频/语音）。
///
/// 优先请求 `/download/messages/{msg_id}/keys/{media_key}?chat_id={chat_id}&scene=chat`；
/// 若上游返回 400/404（例如部分普通文件与语音仅允许走 `uni_api`），自动回退至 `/uni_api/download/file`。
pub(crate) async fn download_media(
    ctx: &MediaContext<'_>,
    chat_id: &str,
    msg_id: &str,
    media_key: &str,
) -> Result<MediaDownloadData> {
    let key = media_key.trim();
    if key.is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "media_key 不能为空".to_owned(),
        ));
    }

    let primary_resp = apply_web_file_headers(
        ctx.client
            .get(ctx.endpoints.media_download_url(msg_id, key)),
        ctx,
    )
    .query(&[("chat_id", chat_id), ("scene", "chat")])
    .send()
    .await
    .map_err(|err| LarkPortError::Upstream {
        message: format!("媒体下载网络传输错误：{err}"),
        retryable: true,
    })?;

    let resp = if matches!(
        primary_resp.status(),
        StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND
    ) {
        let data_param = serde_json::json!({
            "file_key": key,
            "src": {
                "scene_type": 1,
                "entity_id": if msg_id.trim().is_empty() { "0" } else { msg_id.trim() },
                "im_ext": {
                    "chat_id": chat_id,
                }
            }
        })
        .to_string();

        let fallback_resp =
            apply_web_file_headers(ctx.client.get(ctx.endpoints.media_download_uni_url()), ctx)
                .query(&[("data", data_param.as_str())])
                .send()
                .await
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("媒体 uni_api 下载网络传输错误：{err}"),
                    retryable: true,
                })?;
        let fb_status = fallback_resp.status();
        if fb_status.is_success()
            || fb_status == StatusCode::UNAUTHORIZED
            || fb_status == StatusCode::FORBIDDEN
            || fb_status == StatusCode::TOO_MANY_REQUESTS
            || fb_status.is_server_error()
        {
            fallback_resp
        } else {
            primary_resp
        }
    } else {
        primary_resp
    };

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
