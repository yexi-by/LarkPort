use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use base64::Engine as _;
use larkport_types::{LarkPortError, Result};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::handshake::client::{Request, Response};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use url::{Host, Url};

/// Frontier WebSocket 建立 TCP/代理隧道与 TLS/WS 握手的总超时。
const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// HTTP CONNECT 代理响应头最大允许字节数，防止异常代理耗尽内存。
const MAX_PROXY_HEADER_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WsProxyKind {
    HttpConnect,
    Socks5 { remote_dns: bool },
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct WsProxyAuth {
    pub(crate) username: String,
    pub(crate) password: String,
}

impl fmt::Debug for WsProxyAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsProxyAuth")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

/// 经校验的 Frontier WebSocket 代理配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WsProxyConfig {
    pub(crate) kind: WsProxyKind,
    pub(crate) host: Host<String>,
    pub(crate) port: u16,
    pub(crate) auth: Option<WsProxyAuth>,
}

impl WsProxyConfig {
    /// 返回不含账号密码的代理端点描述（供日志与错误信息安全展示）。
    pub(crate) fn endpoint_display(&self) -> String {
        let scheme = match self.kind {
            WsProxyKind::HttpConnect => "http",
            WsProxyKind::Socks5 { remote_dns: false } => "socks5",
            WsProxyKind::Socks5 { remote_dns: true } => "socks5h",
        };
        format!("{scheme}://{}", format_authority(&self.host, self.port))
    }
}

/// 解析并校验 `feishu.proxy_url` 是否被 Frontier WebSocket 代理支持。
///
/// 当前支持：
/// - `http://[user[:pass]@]host[:port]`（HTTP CONNECT 隧道与 Basic 认证）
/// - `socks5://[user[:pass]@]host[:port]`（RFC 1928/1929，本地 DNS 解析）
/// - `socks5h://[user[:pass]@]host[:port]`（RFC 1928/1929，代理端远端 DNS 解析）
pub(crate) fn parse_ws_proxy_config(proxy_url: Option<&str>) -> Result<Option<WsProxyConfig>> {
    let Some(raw) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };

    let url = Url::parse(raw).map_err(|err| {
        LarkPortError::InvalidArgument(format!("feishu.proxy_url 格式无效：{err}"))
    })?;

    let scheme = url.scheme().to_ascii_lowercase();
    let (kind, default_port) = match scheme.as_str() {
        "http" => (WsProxyKind::HttpConnect, 80u16),
        "socks5" => (WsProxyKind::Socks5 { remote_dns: false }, 1080u16),
        "socks5h" => (WsProxyKind::Socks5 { remote_dns: true }, 1080u16),
        other => {
            return Err(LarkPortError::InvalidArgument(format!(
                "feishu.proxy_url 使用了 Frontier WebSocket 暂不支持的代理协议 '{other}'（支持 http://、socks5://、socks5h://）"
            )));
        }
    };

    let host = url
        .host()
        .map(|h| h.to_owned())
        .filter(|h| !matches!(h, Host::Domain(d) if d.is_empty()))
        .ok_or_else(|| {
            LarkPortError::InvalidArgument("feishu.proxy_url 缺少有效的代理主机名".to_owned())
        })?;

    let port = url.port().unwrap_or(default_port);
    if port == 0 {
        return Err(LarkPortError::InvalidArgument(
            "feishu.proxy_url 代理端口不能为 0".to_owned(),
        ));
    }

    let auth = if !url.username().is_empty() || url.password().is_some() {
        let username = percent_decode_component(url.username());
        let password = url
            .password()
            .map(percent_decode_component)
            .unwrap_or_default();
        if matches!(kind, WsProxyKind::Socks5 { .. })
            && (username.len() > 255 || password.len() > 255)
        {
            return Err(LarkPortError::InvalidArgument(
                "SOCKS5 代理用户名与密码长度均不能超过 255 字节".to_owned(),
            ));
        }
        Some(WsProxyAuth { username, password })
    } else {
        None
    };

    Ok(Some(WsProxyConfig {
        kind,
        host,
        port,
        auth,
    }))
}

/// 未显式配置 `feishu.proxy_url` 时，按标准环境变量优先级回退解析 WebSocket 代理
/// （`wss://`：`HTTPS_PROXY`/`ALL_PROXY`；`ws://`：`HTTP_PROXY`/`ALL_PROXY`，同时遵守 `NO_PROXY`），
/// 保持与 `reqwest` 环境变量代理语义一致。
pub(crate) fn resolve_env_ws_proxy(ws_url: &Url) -> Result<Option<WsProxyConfig>> {
    resolve_env_ws_proxy_with(ws_url, |key| std::env::var(key).ok())
}

pub(crate) fn resolve_env_ws_proxy_with<F>(ws_url: &Url, env_get: F) -> Result<Option<WsProxyConfig>>
where
    F: Fn(&str) -> Option<String>,
{
    let no_proxy = env_get("NO_PROXY")
        .filter(|s| !s.trim().is_empty())
        .or_else(|| env_get("no_proxy").filter(|s| !s.trim().is_empty()));
    if let Some(np) = no_proxy.as_deref()
        && is_url_in_no_proxy(ws_url, np)
    {
        return Ok(None);
    }

    let keys: &[&str] = match ws_url.scheme() {
        "wss" => &["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"],
        "ws" => &["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"],
        _ => return Ok(None),
    };
    let raw_proxy = keys
        .iter()
        .find_map(|k| env_get(k).map(|v| v.trim().to_owned()).filter(|v| !v.is_empty()));
    let Some(raw) = raw_proxy else {
        return Ok(None);
    };

    let normalized = if raw.contains("://") {
        raw
    } else {
        format!("http://{raw}")
    };
    parse_ws_proxy_config(Some(&normalized))
}

fn is_url_in_no_proxy(url: &Url, no_proxy: &str) -> bool {
    let Some(target_host) = url.host() else {
        return false;
    };
    let target_port = url.port().or_else(|| match url.scheme() {
        "wss" => Some(443),
        "ws" => Some(80),
        _ => None,
    });
    let target_ip: Option<IpAddr> = match &target_host {
        Host::Ipv4(v4) => Some(IpAddr::V4(*v4)),
        Host::Ipv6(v6) => Some(IpAddr::V6(*v6)),
        Host::Domain(_) => None,
    };
    let target_host_lower = match &target_host {
        Host::Domain(d) => d.trim_end_matches('.').to_ascii_lowercase(),
        Host::Ipv4(v4) => v4.to_string(),
        Host::Ipv6(v6) => v6.to_string(),
    };

    for raw_entry in no_proxy.split(',') {
        let entry = raw_entry.trim();
        if entry.is_empty() {
            continue;
        }
        if entry == "*" {
            return true;
        }
        if entry.contains('/') {
            if let Some(ip) = target_ip
                && ip_matches_cidr(ip, entry)
            {
                return true;
            }
            continue;
        }

        let (entry_host_raw, entry_port) = split_no_proxy_host_port(entry);
        if let Some(req_port) = entry_port
            && target_port != Some(req_port)
        {
            continue;
        }

        let entry_host = entry_host_raw.trim_end_matches('.').to_ascii_lowercase();
        if entry_host.is_empty() {
            continue;
        }

        if let Some(ip) = target_ip {
            if entry_host.parse::<IpAddr>().ok() == Some(ip) {
                return true;
            }
            continue;
        }

        let clean_domain = entry_host.trim_start_matches('.');
        if clean_domain.is_empty() {
            continue;
        }
        if target_host_lower == clean_domain
            || target_host_lower.ends_with(&format!(".{clean_domain}"))
        {
            return true;
        }
    }
    false
}

fn split_no_proxy_host_port(entry: &str) -> (&str, Option<u16>) {
    if let Some(rest) = entry.strip_prefix('[')
        && let Some((host, tail)) = rest.split_once(']')
    {
        let port = tail
            .strip_prefix(':')
            .and_then(|p| p.parse::<u16>().ok());
        return (host, port);
    }
    if entry.parse::<IpAddr>().is_ok() {
        return (entry, None);
    }
    if let Some((host, port_str)) = entry.rsplit_once(':')
        && !host.contains(':')
        && let Ok(port) = port_str.parse::<u16>()
    {
        return (host, Some(port));
    }
    (entry, None)
}

fn ip_matches_cidr(ip: IpAddr, cidr: &str) -> bool {
    let Some((net_str, prefix_str)) = cidr.split_once('/') else {
        return false;
    };
    let Ok(prefix) = prefix_str.trim().parse::<u32>() else {
        return false;
    };
    let net_clean = net_str
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']');
    let Ok(net_ip) = net_clean.parse::<IpAddr>() else {
        return false;
    };
    match (ip, net_ip) {
        (IpAddr::V4(addr), IpAddr::V4(net)) if prefix <= 32 => {
            if prefix == 0 {
                return true;
            }
            let mask = u32::MAX << (32 - prefix);
            (u32::from(addr) & mask) == (u32::from(net) & mask)
        }
        (IpAddr::V6(addr), IpAddr::V6(net)) if prefix <= 128 => {
            if prefix == 0 {
                return true;
            }
            let mask = u128::MAX << (128 - prefix);
            (u128::from(addr) & mask) == (u128::from(net) & mask)
        }
        _ => false,
    }
}

/// 建立 Frontier WebSocket 连接；当显式配置 `proxy` 或命中环境变量代理时先经代理建立 TCP 隧道，
/// 再复用 `tokio_tungstenite::client_async_tls` 完成 `ws://` / `wss://` 握手。
pub(crate) async fn connect_ws_with_proxy(
    ws_req: Request,
    ws_url: &Url,
    proxy: Option<&WsProxyConfig>,
) -> Result<(WebSocketStream<MaybeTlsStream<TcpStream>>, Response)> {
    tokio::time::timeout(
        WS_CONNECT_TIMEOUT,
        connect_ws_with_proxy_inner(ws_req, ws_url, proxy),
    )
    .await
    .map_err(|_| LarkPortError::Upstream {
        message: format!(
            "Frontier WebSocket 连接超时（超过 {} 秒）",
            WS_CONNECT_TIMEOUT.as_secs()
        ),
        retryable: true,
    })?
}

async fn connect_ws_with_proxy_inner(
    ws_req: Request,
    ws_url: &Url,
    proxy: Option<&WsProxyConfig>,
) -> Result<(WebSocketStream<MaybeTlsStream<TcpStream>>, Response)> {
    let env_proxy;
    let proxy_cfg = match proxy {
        Some(cfg) => cfg,
        None => {
            env_proxy = resolve_env_ws_proxy(ws_url)?;
            match env_proxy.as_ref() {
                Some(cfg) => cfg,
                None => {
                    return tokio_tungstenite::connect_async(ws_req)
                        .await
                        .map_err(|err| LarkPortError::Upstream {
                            message: format!("Frontier WebSocket 连接失败：{err}"),
                            retryable: true,
                        });
                }
            }
        }
    };

    let target_host = ws_url
        .host()
        .map(|h| h.to_owned())
        .filter(|h| !matches!(h, Host::Domain(d) if d.is_empty()))
        .ok_or_else(|| {
            LarkPortError::InvalidArgument(format!("Frontier WebSocket URL 缺少主机名：{ws_url}"))
        })?;
    let target_port = ws_url
        .port()
        .or_else(|| match ws_url.scheme() {
            "wss" => Some(443),
            "ws" => Some(80),
            _ => None,
        })
        .ok_or_else(|| {
            LarkPortError::InvalidArgument(format!(
                "Frontier WebSocket URL 协议无效：{}",
                ws_url.scheme()
            ))
        })?;
    if target_port == 0 {
        return Err(LarkPortError::InvalidArgument(
            "Frontier WebSocket URL 端口不能为 0".to_owned(),
        ));
    }

    let stream = match proxy_cfg.kind {
        WsProxyKind::HttpConnect => {
            open_http_connect_tunnel(proxy_cfg, &target_host, target_port).await?
        }
        WsProxyKind::Socks5 { remote_dns } => {
            open_socks5_tunnel(proxy_cfg, &target_host, target_port, remote_dns).await?
        }
    };
    let _ = stream.set_nodelay(true);

    tokio_tungstenite::client_async_tls(ws_req, stream)
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!(
                "经代理 {} 建立 Frontier WebSocket 握手失败：{err}",
                proxy_cfg.endpoint_display()
            ),
            retryable: true,
        })
}

async fn connect_tcp_host(host: &Host<String>, port: u16) -> std::io::Result<TcpStream> {
    match host {
        Host::Ipv4(ip) => TcpStream::connect(SocketAddr::from((*ip, port))).await,
        Host::Ipv6(ip) => TcpStream::connect(SocketAddr::from((*ip, port))).await,
        Host::Domain(domain) => TcpStream::connect((domain.as_str(), port)).await,
    }
}

fn format_authority(host: &Host<String>, port: u16) -> String {
    match host {
        Host::Domain(d) => format!("{d}:{port}"),
        Host::Ipv4(ip) => format!("{ip}:{port}"),
        Host::Ipv6(ip) => format!("[{ip}]:{port}"),
    }
}

async fn open_http_connect_tunnel(
    proxy: &WsProxyConfig,
    target_host: &Host<String>,
    target_port: u16,
) -> Result<TcpStream> {
    let endpoint = proxy.endpoint_display();
    let mut stream =
        connect_tcp_host(&proxy.host, proxy.port)
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("连接 HTTP 代理 {endpoint} 失败：{err}"),
                retryable: true,
            })?;

    let authority = format_authority(target_host, target_port);
    let mut req = format!(
        "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nProxy-Connection: Keep-Alive\r\n"
    );
    if let Some(auth) = &proxy.auth {
        let credentials = format!("{}:{}", auth.username, auth.password);
        let encoded = base64::engine::general_purpose::STANDARD.encode(credentials.as_bytes());
        req.push_str(&format!("Proxy-Authorization: Basic {encoded}\r\n"));
    }
    req.push_str("\r\n");

    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("向 HTTP 代理 {endpoint} 发送 CONNECT 请求失败：{err}"),
            retryable: true,
        })?;
    stream
        .flush()
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("刷新 HTTP 代理 {endpoint} 请求缓冲失败：{err}"),
            retryable: true,
        })?;

    let raw_headers =
        read_http_connect_response(&mut stream)
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("读取 HTTP 代理 {endpoint} CONNECT 响应失败：{err}"),
                retryable: true,
            })?;

    let (status, status_line) =
        parse_http_connect_status(&raw_headers).map_err(|msg| LarkPortError::Upstream {
            message: format!("HTTP 代理 {endpoint} 返回无效 CONNECT 响应：{msg}"),
            retryable: true,
        })?;

    if (200..300).contains(&status) {
        return Ok(stream);
    }
    if status == 407 {
        return Err(LarkPortError::Upstream {
            message: format!(
                "HTTP 代理 {endpoint} 认证失败（407 Proxy Authentication Required）：{status_line}"
            ),
            retryable: false,
        });
    }
    Err(LarkPortError::Upstream {
        message: format!("HTTP 代理 {endpoint} 拒绝 CONNECT 隧道（HTTP {status}）：{status_line}"),
        retryable: true,
    })
}

/// 精确读取 HTTP CONNECT 响应头直至 `\r\n\r\n`，利用 `peek` + 精确 `read_exact` 确保不误吞后续隧道字节。
pub(crate) async fn read_http_connect_response(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut header_buf = Vec::with_capacity(256);
    let mut peek_buf = [0u8; 4096];
    let mut search_buf = Vec::with_capacity(4099);

    loop {
        let n = stream.peek(&mut peek_buf).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "代理在完成 CONNECT 响应前关闭了连接",
            ));
        }

        let tail_len = header_buf.len().min(3);
        search_buf.clear();
        search_buf.extend_from_slice(&header_buf[header_buf.len() - tail_len..]);
        search_buf.extend_from_slice(&peek_buf[..n]);

        if let Some(pos) = search_buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let consume = (pos + 4) - tail_len;
            if header_buf.len() + consume > MAX_PROXY_HEADER_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "HTTP 代理 CONNECT 响应头超出大小上限",
                ));
            }
            stream.read_exact(&mut peek_buf[..consume]).await?;
            header_buf.extend_from_slice(&peek_buf[..consume]);
            return Ok(header_buf);
        }

        if header_buf.len() + n > MAX_PROXY_HEADER_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP 代理 CONNECT 响应头超出大小上限",
            ));
        }
        stream.read_exact(&mut peek_buf[..n]).await?;
        header_buf.extend_from_slice(&peek_buf[..n]);
    }
}

fn parse_http_connect_status(raw: &[u8]) -> std::result::Result<(u16, String), String> {
    let text = String::from_utf8_lossy(raw);
    let status_line = text
        .split("\r\n")
        .next()
        .unwrap_or("")
        .trim_end_matches('\n')
        .trim();
    let mut parts = status_line.split_ascii_whitespace();
    let version = parts
        .next()
        .ok_or_else(|| "响应状态行为空".to_owned())?;
    if !version.eq_ignore_ascii_case("HTTP/1.1") && !version.eq_ignore_ascii_case("HTTP/1.0") {
        return Err(format!("非 HTTP/1.x 响应头：{status_line}"));
    }
    let code_str = parts
        .next()
        .ok_or_else(|| format!("缺少状态码：{status_line}"))?;
    let status: u16 = code_str
        .parse()
        .map_err(|_| format!("非法状态码 '{code_str}'：{status_line}"))?;
    Ok((status, status_line.to_owned()))
}

enum Socks5Target<'a> {
    Ipv4(Ipv4Addr),
    Ipv6(Ipv6Addr),
    Domain(&'a str),
}

async fn open_socks5_tunnel(
    proxy: &WsProxyConfig,
    target_host: &Host<String>,
    target_port: u16,
    remote_dns: bool,
) -> Result<TcpStream> {
    match target_host {
        Host::Ipv4(ip) => {
            open_socks5_tunnel_to_target(proxy, Socks5Target::Ipv4(*ip), target_port).await
        }
        Host::Ipv6(ip) => {
            open_socks5_tunnel_to_target(proxy, Socks5Target::Ipv6(*ip), target_port).await
        }
        Host::Domain(domain) if remote_dns => {
            open_socks5_tunnel_to_target(proxy, Socks5Target::Domain(domain), target_port).await
        }
        Host::Domain(domain) => {
            let resolved = tokio::net::lookup_host((domain.as_str(), target_port))
                .await
                .map_err(|err| LarkPortError::Upstream {
                    message: format!(
                        "SOCKS5 本地解析目标主机 '{domain}' 失败（如需由代理解析域名请改用 socks5h://）：{err}"
                    ),
                    retryable: true,
                })?;

            // 去重并保留多栈解析候选地址（避免双栈环境下首个地址不可达时直接失败）。
            let mut candidates: Vec<IpAddr> = Vec::new();
            for addr in resolved {
                if !candidates.contains(&addr.ip()) {
                    candidates.push(addr.ip());
                    if candidates.len() >= 8 {
                        break;
                    }
                }
            }
            if candidates.is_empty() {
                return Err(LarkPortError::Upstream {
                    message: format!("SOCKS5 本地解析目标主机 '{domain}' 未返回地址"),
                    retryable: true,
                });
            }

            let mut last_err = None;
            for ip in candidates {
                let target = match ip {
                    IpAddr::V4(v4) => Socks5Target::Ipv4(v4),
                    IpAddr::V6(v6) => Socks5Target::Ipv6(v6),
                };
                match open_socks5_tunnel_to_target(proxy, target, target_port).await {
                    Ok(stream) => return Ok(stream),
                    Err(err) if !err.is_retryable() => return Err(err),
                    Err(err) => last_err = Some(err),
                }
            }
            Err(last_err.unwrap_or_else(|| LarkPortError::Upstream {
                message: format!("SOCKS5 本地解析目标主机 '{domain}' 后建立隧道失败"),
                retryable: true,
            }))
        }
    }
}

async fn open_socks5_tunnel_to_target(
    proxy: &WsProxyConfig,
    target: Socks5Target<'_>,
    target_port: u16,
) -> Result<TcpStream> {
    let endpoint = proxy.endpoint_display();
    let mut stream =
        connect_tcp_host(&proxy.host, proxy.port)
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("连接 SOCKS5 代理 {endpoint} 失败：{err}"),
                retryable: true,
            })?;

    // 1. 方法协商（RFC 1928）
    let greeting: &[u8] = if proxy.auth.is_some() {
        &[0x05, 0x02, 0x00, 0x02]
    } else {
        &[0x05, 0x01, 0x00]
    };
    stream
        .write_all(greeting)
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("发送 SOCKS5 代理 {endpoint} 握手失败：{err}"),
            retryable: true,
        })?;

    let mut method_reply = [0u8; 2];
    stream
        .read_exact(&mut method_reply)
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("读取 SOCKS5 代理 {endpoint} 认证协商响应失败：{err}"),
            retryable: true,
        })?;
    if method_reply[0] != 0x05 {
        return Err(LarkPortError::Upstream {
            message: format!(
                "SOCKS5 代理 {endpoint} 返回非法的协议版本 0x{:02x}",
                method_reply[0]
            ),
            retryable: true,
        });
    }

    match method_reply[1] {
        0x00 => {}
        0x02 => {
            let Some(auth) = &proxy.auth else {
                return Err(LarkPortError::Upstream {
                    message: format!("SOCKS5 代理 {endpoint} 要求用户名/密码认证，但未提供凭证"),
                    retryable: false,
                });
            };
            let u_bytes = auth.username.as_bytes();
            let p_bytes = auth.password.as_bytes();
            let u_len = u8::try_from(u_bytes.len()).map_err(|_| {
                LarkPortError::InvalidArgument("SOCKS5 代理用户名超过 255 字节".to_owned())
            })?;
            let p_len = u8::try_from(p_bytes.len()).map_err(|_| {
                LarkPortError::InvalidArgument("SOCKS5 代理密码超过 255 字节".to_owned())
            })?;

            // RFC 1929 用户名/密码子协商
            let mut auth_req = Vec::with_capacity(3 + u_bytes.len() + p_bytes.len());
            auth_req.push(0x01);
            auth_req.push(u_len);
            auth_req.extend_from_slice(u_bytes);
            auth_req.push(p_len);
            auth_req.extend_from_slice(p_bytes);
            stream
                .write_all(&auth_req)
                .await
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("发送 SOCKS5 代理 {endpoint} 认证请求失败：{err}"),
                    retryable: true,
                })?;

            let mut auth_reply = [0u8; 2];
            stream
                .read_exact(&mut auth_reply)
                .await
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("读取 SOCKS5 代理 {endpoint} 认证结果失败：{err}"),
                    retryable: true,
                })?;
            if auth_reply[0] != 0x01 {
                return Err(LarkPortError::Upstream {
                    message: format!(
                        "SOCKS5 代理 {endpoint} 认证响应版本非法 0x{:02x}",
                        auth_reply[0]
                    ),
                    retryable: true,
                });
            }
            if auth_reply[1] != 0x00 {
                return Err(LarkPortError::Upstream {
                    message: format!(
                        "SOCKS5 代理 {endpoint} 用户名/密码认证失败（status=0x{:02x}）",
                        auth_reply[1]
                    ),
                    retryable: false,
                });
            }
        }
        0xFF => {
            return Err(LarkPortError::Upstream {
                message: format!("SOCKS5 代理 {endpoint} 拒绝了客户端提供的认证方式（0xFF）"),
                retryable: false,
            });
        }
        other => {
            return Err(LarkPortError::Upstream {
                message: format!("SOCKS5 代理 {endpoint} 选择了不支持的认证方式 0x{other:02x}"),
                retryable: false,
            });
        }
    }

    // 2. 发送 CONNECT 命令（RFC 1928 §4）
    let mut connect_req = Vec::with_capacity(64);
    connect_req.extend_from_slice(&[0x05, 0x01, 0x00]);
    match target {
        Socks5Target::Ipv4(ip) => {
            connect_req.push(0x01);
            connect_req.extend_from_slice(&ip.octets());
        }
        Socks5Target::Ipv6(ip) => {
            connect_req.push(0x04);
            connect_req.extend_from_slice(&ip.octets());
        }
        Socks5Target::Domain(domain) => {
            let d_bytes = domain.as_bytes();
            let d_len = u8::try_from(d_bytes.len()).map_err(|_| {
                LarkPortError::InvalidArgument(format!("目标域名 '{domain}' 超过 255 字节"))
            })?;
            connect_req.push(0x03);
            connect_req.push(d_len);
            connect_req.extend_from_slice(d_bytes);
        }
    }
    connect_req.extend_from_slice(&target_port.to_be_bytes());

    stream
        .write_all(&connect_req)
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("发送 SOCKS5 代理 {endpoint} CONNECT 请求失败：{err}"),
            retryable: true,
        })?;
    stream
        .flush()
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("刷新 SOCKS5 代理 {endpoint} 请求缓冲失败：{err}"),
            retryable: true,
        })?;

    // 3. 读取 CONNECT 响应（RFC 1928 §6）
    let mut rep_hdr = [0u8; 4];
    stream
        .read_exact(&mut rep_hdr)
        .await
        .map_err(|err| LarkPortError::Upstream {
            message: format!("读取 SOCKS5 代理 {endpoint} CONNECT 响应头失败：{err}"),
            retryable: true,
        })?;
    if rep_hdr[0] != 0x05 {
        return Err(LarkPortError::Upstream {
            message: format!(
                "SOCKS5 代理 {endpoint} CONNECT 响应版本非法 0x{:02x}",
                rep_hdr[0]
            ),
            retryable: true,
        });
    }
    if rep_hdr[1] != 0x00 {
        return Err(LarkPortError::Upstream {
            message: format!(
                "SOCKS5 代理 {endpoint} 建立隧道失败（rep=0x{:02x}：{}）",
                rep_hdr[1],
                socks5_reply_desc(rep_hdr[1])
            ),
            retryable: true,
        });
    }

    // 消耗 BND.ADDR + BND.PORT，保证底层 TCP 流对齐后续 TLS/WebSocket 字节
    match rep_hdr[3] {
        0x01 => {
            let mut drain = [0u8; 6];
            stream
                .read_exact(&mut drain)
                .await
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("读取 SOCKS5 代理 {endpoint} IPv4 绑定地址失败：{err}"),
                    retryable: true,
                })?;
        }
        0x03 => {
            let mut len_buf = [0u8; 1];
            stream
                .read_exact(&mut len_buf)
                .await
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("读取 SOCKS5 代理 {endpoint} 域名绑定长度失败：{err}"),
                    retryable: true,
                })?;
            let mut drain = vec![0u8; usize::from(len_buf[0]) + 2];
            stream
                .read_exact(&mut drain)
                .await
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("读取 SOCKS5 代理 {endpoint} 域名绑定地址失败：{err}"),
                    retryable: true,
                })?;
        }
        0x04 => {
            let mut drain = [0u8; 18];
            stream
                .read_exact(&mut drain)
                .await
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("读取 SOCKS5 代理 {endpoint} IPv6 绑定地址失败：{err}"),
                    retryable: true,
                })?;
        }
        other => {
            return Err(LarkPortError::Upstream {
                message: format!("SOCKS5 代理 {endpoint} 返回无效绑定地址类型 0x{other:02x}"),
                retryable: true,
            });
        }
    }

    Ok(stream)
}

const fn socks5_reply_desc(code: u8) -> &'static str {
    match code {
        0x01 => "通用 SOCKS 服务失败",
        0x02 => "代理规则集拒绝连接",
        0x03 => "目标网络不可达",
        0x04 => "目标主机不可达",
        0x05 => "目标主机拒绝连接",
        0x06 => "TTL 过期",
        0x07 => "不支持的命令",
        0x08 => "不支持的地址类型",
        _ => "未知错误",
    }
}

fn percent_decode_component(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
