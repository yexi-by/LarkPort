use std::fs;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::thread;

use chrono::{DateTime, Utc};
use larkport_types::{
    AccountStatus, AccountStatusChangedData, AccountSummary, ChatDetail, ChatSummary, ChatType,
    ChatterInfo, ChatterType, DeliveryMode, EventEnvelope, EventReplayQuery, EventReplayResponse,
    LarkPortError, MessageRecalledData, MessageType, NormalizedMessage, Region, Result,
    ThreadScope,
};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use tokio::sync::{broadcast, oneshot};

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS accounts (
    account_id      TEXT PRIMARY KEY,
    region          TEXT NOT NULL,
    user_id         TEXT,
    user_name       TEXT,
    status          TEXT NOT NULL,
    last_error      TEXT,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS chats (
    account_id      TEXT NOT NULL,
    chat_id         TEXT NOT NULL,
    chat_type       TEXT NOT NULL,
    is_thread_chat  INTEGER NOT NULL DEFAULT 0,
    is_self_chat    INTEGER NOT NULL DEFAULT 0,
    name            TEXT,
    last_position   INTEGER NOT NULL DEFAULT 0,
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (account_id, chat_id)
);

CREATE TABLE IF NOT EXISTS chatters (
    account_id      TEXT NOT NULL,
    chatter_id      TEXT NOT NULL,
    name            TEXT,
    chatter_type    TEXT NOT NULL,
    cached_at       INTEGER NOT NULL,
    PRIMARY KEY (account_id, chatter_id)
);

CREATE TABLE IF NOT EXISTS messages (
    account_id        TEXT NOT NULL,
    msg_id            TEXT NOT NULL,
    chat_id           TEXT NOT NULL,
    position          INTEGER,
    sender_id         TEXT NOT NULL,
    msg_type          TEXT NOT NULL,
    scope             TEXT NOT NULL,
    reply_anchor      TEXT,
    root_id           TEXT,
    parent_id         TEXT,
    at_me             INTEGER NOT NULL DEFAULT 0,
    is_self           INTEGER NOT NULL DEFAULT 0,
    sent_by_larkport  INTEGER NOT NULL DEFAULT 0,
    text_summary      TEXT NOT NULL,
    payload_json      TEXT NOT NULL,
    created_at        INTEGER NOT NULL,
    ingested_at       INTEGER NOT NULL,
    PRIMARY KEY (account_id, msg_id)
);
CREATE INDEX IF NOT EXISTS idx_messages_chat_pos ON messages(account_id, chat_id, position DESC);
CREATE INDEX IF NOT EXISTS idx_messages_chat_time ON messages(account_id, chat_id, created_at DESC);

CREATE TABLE IF NOT EXISTS events (
    seq_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id        TEXT NOT NULL UNIQUE,
    event_type      TEXT NOT NULL,
    account_id      TEXT NOT NULL,
    chat_id         TEXT,
    msg_id          TEXT,
    delivery_mode   TEXT NOT NULL,
    envelope_json   TEXT NOT NULL,
    created_at      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_account_seq ON events(account_id, seq_id);
CREATE INDEX IF NOT EXISTS idx_events_chat_seq ON events(chat_id, seq_id);
CREATE INDEX IF NOT EXISTS idx_events_account_msg ON events(account_id, msg_id, event_type);

CREATE TABLE IF NOT EXISTS outbound_fingerprints (
    account_id      TEXT NOT NULL,
    cid             TEXT NOT NULL,
    msg_id          TEXT,
    created_at      INTEGER NOT NULL,
    PRIMARY KEY (account_id, cid)
);
CREATE INDEX IF NOT EXISTS idx_outbound_msg_id ON outbound_fingerprints(account_id, msg_id);
"#;

type DbJob = Box<dyn FnOnce(&mut Connection, &broadcast::Sender<Arc<EventEnvelope>>) + Send>;

/// SQLite WAL 存储的异步非阻塞句柄。
///
/// 所有 SQLite 操作均在独立的后台系统线程上顺序执行，避免阻塞 Tokio 运行时线程，
/// 同时确保全局 `seq_id` 分配与事件广播顺序严格单调递增。
#[derive(Clone)]
pub struct Store {
    tx: std_mpsc::Sender<DbJob>,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store").finish_non_exhaustive()
    }
}

impl Store {
    /// 以 WAL 模式打开（或初始化）`<db_path>`，并启动专用的 SQLite 工作线程。
    pub async fn open(
        db_path: PathBuf,
        event_bus: broadcast::Sender<Arc<EventEnvelope>>,
    ) -> Result<Self> {
        if let Some(parent) = db_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|err| {
                LarkPortError::Internal(format!(
                    "创建 SQLite 目录 '{}' 失败: {err}",
                    parent.display()
                ))
            })?;
        }

        let (tx, rx) = std_mpsc::channel::<DbJob>();
        let (init_tx, init_rx) = oneshot::channel::<Result<()>>();

        thread::Builder::new()
            .name("larkport-sqlite".to_owned())
            .spawn(move || {
                let open_res = open_and_init_connection(&db_path);
                let mut conn = match open_res {
                    Ok(conn) => {
                        let _ = init_tx.send(Ok(()));
                        conn
                    }
                    Err(err) => {
                        let _ = init_tx.send(Err(err));
                        return;
                    }
                };

                while let Ok(job) = rx.recv() {
                    job(&mut conn, &event_bus);
                }
            })
            .map_err(|err| LarkPortError::Internal(format!("启动 SQLite 工作线程失败: {err}")))?;

        init_rx.await.map_err(|_| {
            LarkPortError::Internal("SQLite 工作线程在初始化完成前退出".to_owned())
        })??;

        Ok(Self { tx })
    }

    async fn exec<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection, &broadcast::Sender<Arc<EventEnvelope>>) -> Result<T>
            + Send
            + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        let job: DbJob = Box::new(move |conn, bus| {
            let _ = reply_tx.send(f(conn, bus));
        });
        self.tx
            .send(job)
            .map_err(|_| LarkPortError::Internal("SQLite 工作线程已停止".to_owned()))?;
        reply_rx
            .await
            .map_err(|_| LarkPortError::Internal("SQLite 工作线程已关闭响应通道".to_owned()))?
    }

    /// 返回当前 SQLite `journal_mode` 配置值（预期为 `"wal"`）。
    pub async fn journal_mode(&self) -> Result<String> {
        self.exec(|conn, _| {
            let mode: String = conn
                .query_row("PRAGMA journal_mode;", [], |row| row.get(0))
                .map_err(sqlite_err)?;
            Ok(mode)
        })
        .await
    }

    /// 返回所有非内部用户表名，按字母序升序排列。
    pub async fn table_names(&self) -> Result<Vec<String>> {
        self.exec(|conn, _| {
            let mut stmt = conn
                .prepare(
                    "SELECT name FROM sqlite_master \
                     WHERE type = 'table' AND name NOT LIKE 'sqlite_%' \
                     ORDER BY name ASC",
                )
                .map_err(sqlite_err)?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(sqlite_err)?;
            let mut names = Vec::new();
            for row in rows {
                names.push(row.map_err(sqlite_err)?);
            }
            Ok(names)
        })
        .await
    }

    /// 账号移除后保留归档归属，只有显式清库才能释放别名。
    pub(crate) async fn bind_identity(
        &self,
        account_id: &str,
        region: Region,
        user_id: &str,
    ) -> Result<()> {
        let account = account_id.to_owned();
        let user = user_id.to_owned();
        self.exec(move |conn, _| {
            let args = params![account, region.as_str(), user];
            conn.execute("INSERT OR IGNORE INTO account_owners(account_id, region, user_id) VALUES (?1, ?2, ?3)", args)
                .map_err(sqlite_err)?;
            let matches: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM account_owners WHERE account_id=?1 AND region=?2 AND user_id=?3)",
                args, |r| r.get(0)).map_err(sqlite_err)?;
            if !matches {
                return Err(LarkPortError::Conflict(format!(
                    "账号别名 '{account}' 已有关联归档。请用原账号登录，或为新账号选择其他别名。"
                )));
            }
            Ok(())
        }).await
    }

    /// 插入或更新账号记录。
    pub async fn upsert_account(&self, summary: &AccountSummary) -> Result<()> {
        let summary = summary.clone();
        self.exec(move |conn, _| {
            conn.execute(
                "INSERT INTO accounts (account_id, region, user_id, user_name, status, last_error, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(account_id) DO UPDATE SET
                     region = excluded.region,
                     user_id = COALESCE(excluded.user_id, accounts.user_id),
                     user_name = COALESCE(excluded.user_name, accounts.user_name),
                     status = excluded.status,
                     last_error = excluded.last_error,
                     updated_at = excluded.updated_at",
                params![
                    summary.account_id,
                    summary.region.as_str(),
                    summary.user_id,
                    summary.user_name,
                    summary.status.as_str(),
                    summary.last_error,
                    summary.updated_at.timestamp_millis(),
                ],
            )
            .map_err(sqlite_err)?;
            Ok(())
        })
        .await
    }

    /// 更新账号状态；若状态发生变化，则持久化并广播 `account.status_changed` 事件。
    pub async fn set_account_status_and_emit(
        &self,
        account_id: String,
        region: Region,
        user_id: Option<String>,
        user_name: Option<String>,
        status: AccountStatus,
        last_error: Option<String>,
    ) -> Result<(AccountSummary, Option<Arc<EventEnvelope>>)> {
        self.exec(move |conn, bus| {
            let now = Utc::now();
            let now_ms = now.timestamp_millis();
            let tx = conn.transaction().map_err(sqlite_err)?;

            let prev_status: Option<AccountStatus> = tx
                .query_row(
                    "SELECT status FROM accounts WHERE account_id = ?1",
                    params![account_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(sqlite_err)?
                .and_then(|s| AccountStatus::from_str(&s).ok());

            tx.execute(
                "INSERT INTO accounts (account_id, region, user_id, user_name, status, last_error, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(account_id) DO UPDATE SET
                     region = excluded.region,
                     user_id = COALESCE(excluded.user_id, accounts.user_id),
                     user_name = COALESCE(excluded.user_name, accounts.user_name),
                     status = excluded.status,
                     last_error = excluded.last_error,
                     updated_at = excluded.updated_at",
                params![
                    account_id,
                    region.as_str(),
                    user_id,
                    user_name,
                    status.as_str(),
                    last_error,
                    now_ms,
                ],
            )
            .map_err(sqlite_err)?;

            let summary = read_account_row(&tx, &account_id)?
                .ok_or_else(|| LarkPortError::Internal("更新账号记录后未查询到对应行".to_owned()))?;

            let emitted = if prev_status != Some(status) {
                let previous_status = prev_status.unwrap_or(AccountStatus::Idle);
                let data = AccountStatusChangedData {
                    previous_status,
                    status,
                    reason: last_error.clone(),
                    action_required: status.requires_action(),
                };
                let envelope = insert_event_in_tx(
                    &tx,
                    &account_id,
                    None,
                    None,
                    DeliveryMode::System,
                    now_ms,
                    |seq_id| EventEnvelope::account_status_changed(seq_id, &account_id, region, data),
                )?;
                Some(Arc::new(envelope))
            } else {
                None
            };

            tx.commit().map_err(sqlite_err)?;

            if let Some(ref env) = emitted {
                let _ = bus.send(Arc::clone(env));
            }
            Ok((summary, emitted))
        })
        .await
    }

    /// 查询单个账号摘要。
    pub async fn get_account(&self, account_id: &str) -> Result<Option<AccountSummary>> {
        let account_id = account_id.to_owned();
        self.exec(move |conn, _| read_account_row(conn, &account_id))
            .await
    }

    /// 列出全部已配置账号，按 `account_id` 升序排列。
    pub async fn list_accounts(&self) -> Result<Vec<AccountSummary>> {
        self.exec(|conn, _| {
            let mut stmt = conn
                .prepare(
                    "SELECT account_id, region, user_id, user_name, status, last_error, updated_at
                     FROM accounts ORDER BY account_id ASC",
                )
                .map_err(sqlite_err)?;
            let rows = stmt.query_map([], map_account_row).map_err(sqlite_err)?;
            let mut accounts = Vec::new();
            for row in rows {
                accounts.push(row.map_err(sqlite_err)??);
            }
            Ok(accounts)
        })
        .await
    }

    /// 删除账号记录，可选同时清除所有关联表中的历史数据。
    pub async fn delete_account(&self, account_id: &str, purge_data: bool) -> Result<bool> {
        let account_id = account_id.to_owned();
        self.exec(move |conn, _| {
            let tx = conn.transaction().map_err(sqlite_err)?;
            let mut deleted = tx
                .execute(
                    "DELETE FROM accounts WHERE account_id = ?1",
                    params![account_id],
                )
                .map_err(sqlite_err)?;

            if purge_data {
                deleted += tx
                    .execute(
                        "DELETE FROM account_owners WHERE account_id=?1",
                        params![account_id],
                    )
                    .map_err(sqlite_err)?;
                tx.execute(
                    "DELETE FROM chats WHERE account_id = ?1",
                    params![account_id],
                )
                .map_err(sqlite_err)?;
                tx.execute(
                    "DELETE FROM chatters WHERE account_id = ?1",
                    params![account_id],
                )
                .map_err(sqlite_err)?;
                tx.execute(
                    "DELETE FROM messages WHERE account_id = ?1",
                    params![account_id],
                )
                .map_err(sqlite_err)?;
                tx.execute(
                    "DELETE FROM events WHERE account_id = ?1",
                    params![account_id],
                )
                .map_err(sqlite_err)?;
                tx.execute(
                    "DELETE FROM outbound_fingerprints WHERE account_id = ?1",
                    params![account_id],
                )
                .map_err(sqlite_err)?;
            }

            tx.commit().map_err(sqlite_err)?;
            Ok(deleted > 0)
        })
        .await
    }

    /// 插入或更新会话元数据，但不推进 `last_position`（以保持补拉缺口检测准确）。
    pub async fn upsert_chat_metadata(&self, account_id: &str, detail: &ChatDetail) -> Result<()> {
        let account_id = account_id.to_owned();
        let detail = detail.clone();
        self.exec(move |conn, _| upsert_chat_metadata_conn(conn, &account_id, &detail))
            .await
    }

    /// 补拉确认 `[start..=new_pos]` 区间后，单调推进 `chats.last_position`。
    pub async fn advance_chat_last_position(
        &self,
        account_id: &str,
        chat_id: &str,
        new_pos: i64,
    ) -> Result<()> {
        let account_id = account_id.to_owned();
        let chat_id = chat_id.to_owned();
        self.exec(move |conn, _| {
            let now_ms = Utc::now().timestamp_millis();
            conn.execute(
                "UPDATE chats
                 SET last_position = MAX(last_position, ?3), updated_at = ?4
                 WHERE account_id = ?1 AND chat_id = ?2",
                params![account_id, chat_id, new_pos, now_ms],
            )
            .map_err(sqlite_err)?;
            Ok(())
        })
        .await
    }

    /// 查询单个会话及其所属 `account_id`（可按 `account_id` 限定范围）。
    pub async fn get_chat(
        &self,
        account_id: Option<&str>,
        chat_id: &str,
    ) -> Result<Option<(String, ChatDetail)>> {
        let account_id = account_id.map(str::to_owned);
        let chat_id = chat_id.to_owned();
        self.exec(move |conn, _| {
            if let Some(aid) = account_id {
                conn.query_row(
                    "SELECT account_id, chat_id, chat_type, is_thread_chat, is_self_chat, name, last_position, updated_at
                     FROM chats WHERE account_id = ?1 AND chat_id = ?2",
                    params![aid, chat_id],
                    map_chat_row,
                )
                .optional()
                .map_err(sqlite_err)
            } else {
                conn.query_row(
                    "SELECT account_id, chat_id, chat_type, is_thread_chat, is_self_chat, name, last_position, updated_at
                     FROM chats WHERE chat_id = ?1
                     ORDER BY updated_at DESC LIMIT 1",
                    params![chat_id],
                    map_chat_row,
                )
                .optional()
                .map_err(sqlite_err)
            }
        })
        .await
    }

    /// 列出本地缓存的会话列表，支持按 `account_id` 和不区分大小写的 `query` 子串过滤。
    pub async fn list_chats(
        &self,
        account_id: Option<&str>,
        query: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ChatDetail>> {
        let account_id = account_id.map(str::to_owned);
        let query = query
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .map(str::to_owned);
        let limit = limit.clamp(1, 500) as i64;

        self.exec(move |conn, _| {
            let mut sql = String::from(
                "SELECT account_id, chat_id, chat_type, is_thread_chat, is_self_chat, name, last_position, updated_at
                 FROM chats WHERE 1=1",
            );
            let mut values: Vec<SqlValue> = Vec::new();
            if let Some(aid) = account_id {
                sql.push_str(" AND account_id = ?");
                values.push(SqlValue::Text(aid));
            }
            if let Some(q) = query {
                let pattern = format!("%{}%", q.to_lowercase());
                sql.push_str(" AND (LOWER(COALESCE(name, '')) LIKE ? OR LOWER(chat_id) LIKE ?)");
                values.push(SqlValue::Text(pattern.clone()));
                values.push(SqlValue::Text(pattern));
            }
            sql.push_str(" ORDER BY updated_at DESC, chat_id ASC LIMIT ?");
            values.push(SqlValue::Integer(limit));

            let mut stmt = conn.prepare(&sql).map_err(sqlite_err)?;
            let rows = stmt
                .query_map(params_from_iter(values), map_chat_row)
                .map_err(sqlite_err)?;
            let mut chats = Vec::new();
            for row in rows {
                let (_, detail) = row.map_err(sqlite_err)?;
                chats.push(detail);
            }
            Ok(chats)
        })
        .await
    }

    /// 查询本地缓存的联系人信息及其 `cached_at` 毫秒时间戳。
    pub async fn get_chatter(
        &self,
        account_id: &str,
        chatter_id: &str,
    ) -> Result<Option<(ChatterInfo, i64)>> {
        let account_id = account_id.to_owned();
        let chatter_id = chatter_id.to_owned();
        self.exec(move |conn, _| {
            conn.query_row(
                "SELECT chatter_id, name, chatter_type, cached_at
                 FROM chatters WHERE account_id = ?1 AND chatter_id = ?2",
                params![account_id, chatter_id],
                |row| {
                    let chatter_id: String = row.get(0)?;
                    let name: Option<String> = row.get(1)?;
                    let chatter_type_str: String = row.get(2)?;
                    let cached_at: i64 = row.get(3)?;
                    Ok((
                        ChatterInfo {
                            chatter_id,
                            name,
                            chatter_type: parse_chatter_type(&chatter_type_str),
                        },
                        cached_at,
                    ))
                },
            )
            .optional()
            .map_err(sqlite_err)
        })
        .await
    }

    /// 批量写入或更新本地联系人缓存。
    pub async fn upsert_chatters(&self, account_id: &str, chatters: &[ChatterInfo]) -> Result<()> {
        if chatters.is_empty() {
            return Ok(());
        }
        let account_id = account_id.to_owned();
        let chatters = chatters.to_vec();
        self.exec(move |conn, _| {
            let now_ms = Utc::now().timestamp_millis();
            let tx = conn.transaction().map_err(sqlite_err)?;
            {
                let mut stmt = tx
                    .prepare(
                        "INSERT INTO chatters (account_id, chatter_id, name, chatter_type, cached_at)
                         VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT(account_id, chatter_id) DO UPDATE SET
                             name = COALESCE(excluded.name, chatters.name),
                             chatter_type = CASE
                                 WHEN excluded.chatter_type != 'unknown' THEN excluded.chatter_type
                                 ELSE chatters.chatter_type
                             END,
                             cached_at = excluded.cached_at",
                    )
                    .map_err(sqlite_err)?;
                for chatter in &chatters {
                    stmt.execute(params![
                        account_id,
                        chatter.chatter_id,
                        chatter.name,
                        chatter_type_to_str(chatter.chatter_type),
                        now_ms,
                    ])
                    .map_err(sqlite_err)?;
                }
            }
            tx.commit().map_err(sqlite_err)?;
            Ok(())
        })
        .await
    }

    /// 发送出站消息前预先登记客户端生成的 `cid`。
    pub async fn register_outbound_cid(&self, account_id: &str, cid: &str) -> Result<()> {
        let account_id = account_id.to_owned();
        let cid = cid.to_owned();
        self.exec(move |conn, _| {
            let now_ms = Utc::now().timestamp_millis();
            conn.execute(
                "INSERT INTO outbound_fingerprints (account_id, cid, msg_id, created_at)
                 VALUES (?1, ?2, NULL, ?3)
                 ON CONFLICT(account_id, cid) DO UPDATE SET created_at = excluded.created_at",
                params![account_id, cid, now_ms],
            )
            .map_err(sqlite_err)?;
            Ok(())
        })
        .await
    }

    /// 在 `outbound_fingerprints` 中将上游返回的 `msg_id` 关联到 `cid`。
    pub async fn register_outbound_msg_id(
        &self,
        account_id: &str,
        cid: &str,
        msg_id: &str,
    ) -> Result<()> {
        let account_id = account_id.to_owned();
        let cid = cid.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(move |conn, _| {
            let now_ms = Utc::now().timestamp_millis();
            let tx = conn.transaction().map_err(sqlite_err)?;
            tx.execute(
                "INSERT INTO outbound_fingerprints (account_id, cid, msg_id, created_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(account_id, cid) DO UPDATE SET
                     msg_id = excluded.msg_id,
                     created_at = excluded.created_at",
                params![account_id, cid, msg_id, now_ms],
            )
            .map_err(sqlite_err)?;
            // 若消息回显先于发送回执归档，将出站来源同步到持久快照。
            tx.execute(
                "UPDATE messages SET sent_by_larkport=1,
                 payload_json=json_set(payload_json,'$.flags.sent_by_larkport',json('true'))
                 WHERE account_id=?1 AND msg_id=?2 AND sent_by_larkport=0",
                params![account_id, msg_id],
            )
            .map_err(sqlite_err)?;
            tx.execute(
                "UPDATE events SET envelope_json=json_set(envelope_json,'$.data.flags.sent_by_larkport',json('true'))
                 WHERE account_id=?1 AND msg_id=?2 AND event_type='message.received'
                 AND json_extract(envelope_json,'$.data.flags.sent_by_larkport') IS NOT 1",
                params![account_id, msg_id],
            ).map_err(sqlite_err)?;
            tx.commit().map_err(sqlite_err)?;
            Ok(())
        })
        .await
    }

    /// 判断 `msg_id_or_cid` 是否命中已登记的出站指纹（匹配 `msg_id` 或 `cid`）。
    pub async fn has_outbound_fingerprint(
        &self,
        account_id: &str,
        msg_id_or_cid: &str,
    ) -> Result<bool> {
        let account_id = account_id.to_owned();
        let needle = msg_id_or_cid.to_owned();
        self.exec(move |conn, _| {
            let found: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM outbound_fingerprints
                     WHERE account_id = ?1 AND (msg_id = ?2 OR cid = ?2)
                     LIMIT 1",
                    params![account_id, needle],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sqlite_err)?;
            Ok(found.is_some())
        })
        .await
    }

    /// 原子持久化规范化消息（按 `(account_id, msg_id)` 去重）、分配全局单调 `seq_id`、
    /// 写入 `events` 表并向广播总线发送 `EventEnvelope`。
    ///
    /// 编辑和撤回更新归档，已推送的消息不重复广播。
    pub async fn ingest_message_and_emit(
        &self,
        account_id: &str,
        region: Region,
        mode: DeliveryMode,
        msg: NormalizedMessage,
    ) -> Result<Option<Arc<EventEnvelope>>> {
        let account_id = account_id.to_owned();
        self.exec(move |conn, bus| {
            let now_ms = Utc::now().timestamp_millis();
            let tx = conn.transaction().map_err(sqlite_err)?;

            let mut msg = msg;
            merge_message(&tx, &account_id, &mut msg, now_ms)?;
            // 归档与首次投递独立。标记随快照保留，事件清理后也不会再次唤醒。
            if msg.flags.recalled || tx.execute(
                "UPDATE messages SET published=1 WHERE account_id=?1 AND msg_id=?2 AND published=0",
                params![account_id, msg.msg_id],
            ).map_err(sqlite_err)? == 0 {
                tx.commit().map_err(sqlite_err)?;
                return Ok(None);
            }

            let existing_pos: Option<i64> = tx
                .query_row(
                    "SELECT last_position FROM chats WHERE account_id = ?1 AND chat_id = ?2",
                    params![account_id, msg.chat.chat_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sqlite_err)?;

            match existing_pos {
                None => {
                    let init_pos = if mode == DeliveryMode::Realtime {
                        msg.position.unwrap_or(0)
                    } else {
                        0
                    };
                    tx.execute(
                        "INSERT INTO chats (account_id, chat_id, chat_type, is_thread_chat, is_self_chat, name, last_position, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                        params![
                            account_id,
                            msg.chat.chat_id,
                            chat_type_to_str(msg.chat.chat_type),
                            i32::from(msg.chat.is_thread_chat),
                            i32::from(msg.chat.is_self_chat),
                            msg.chat.name,
                            init_pos,
                            now_ms,
                        ],
                    )
                    .map_err(sqlite_err)?;
                }
                Some(local_pos) => {
                    // 仅当实时消息位置严格连续（`pos == local_pos + 1`）时才推进 `last_position`，
                    // 以免掩盖中间缺口导致补拉引擎漏拉。
                    let next_pos = if mode == DeliveryMode::Realtime
                        && let Some(pos) = msg.position
                        && pos == local_pos + 1
                    {
                        pos
                    } else {
                        local_pos
                    };
                    tx.execute(
                        "UPDATE chats SET
                            chat_type = CASE WHEN ?3 != 'unknown' THEN ?3 ELSE chat_type END,
                            is_thread_chat = MAX(is_thread_chat, ?4),
                            is_self_chat = MAX(is_self_chat, ?5),
                            name = COALESCE(?6, name),
                            last_position = ?7,
                            updated_at = ?8
                         WHERE account_id = ?1 AND chat_id = ?2",
                        params![
                            account_id,
                            msg.chat.chat_id,
                            chat_type_to_str(msg.chat.chat_type),
                            i32::from(msg.chat.is_thread_chat),
                            i32::from(msg.chat.is_self_chat),
                            msg.chat.name,
                            next_pos,
                            now_ms,
                        ],
                    )
                    .map_err(sqlite_err)?;
                }
            }

            let chat_id = msg.chat.chat_id.clone();
            let msg_id = msg.msg_id.clone();
            let msg_created_ms = msg.created_at.timestamp_millis();
            let envelope = insert_event_in_tx(
                &tx,
                &account_id,
                Some(&chat_id),
                Some(&msg_id),
                mode,
                msg_created_ms,
                |seq_id| EventEnvelope::message_received(seq_id, &account_id, region, mode, msg),
            )?;

            tx.commit().map_err(sqlite_err)?;

            let arc = Arc::new(envelope);
            let _ = bus.send(Arc::clone(&arc));
            Ok(Some(arc))
        })
        .await
    }

    /// 同步按需拉取的消息并返回合并后的快照，保持实时订阅水位和事件序列不变。
    pub async fn sync_messages(
        &self,
        account_id: &str,
        mut messages: Vec<NormalizedMessage>,
    ) -> Result<Vec<NormalizedMessage>> {
        let account_id = account_id.to_owned();
        self.exec(move |conn, _| {
            let now_ms = Utc::now().timestamp_millis();
            let tx = conn.transaction().map_err(sqlite_err)?;
            for msg in &mut messages {
                merge_message(&tx, &account_id, msg, now_ms)?;
            }
            tx.commit().map_err(sqlite_err)?;
            Ok(messages)
        })
        .await
    }

    /// 主动撤回成功后立即更新本地快照，事件仍由飞书推送统一发布。
    pub async fn mark_recalled(&self, account_id: &str, msg_id: &str) -> Result<()> {
        let account_id = account_id.to_owned();
        let msg_id = msg_id.to_owned();
        self.exec(move |conn, _| mark_recalled(conn, &account_id, &msg_id))
            .await
    }

    /// 持久化并广播 `message.recalled` 事件。
    pub async fn emit_message_recalled(
        &self,
        account_id: &str,
        region: Region,
        recalled: MessageRecalledData,
    ) -> Result<Arc<EventEnvelope>> {
        let account_id = account_id.to_owned();
        self.exec(move |conn, bus| {
            let tx = conn.transaction().map_err(sqlite_err)?;
            let chat_id = recalled.chat_id.clone();
            let msg_id = recalled.msg_id.clone();
            let created_ms = recalled.recalled_at.timestamp_millis();
            mark_recalled(&tx, &account_id, &msg_id)?;

            let envelope = insert_event_in_tx(
                &tx,
                &account_id,
                Some(&chat_id),
                Some(&msg_id),
                DeliveryMode::Realtime,
                created_ms,
                |seq_id| EventEnvelope::message_recalled(seq_id, &account_id, region, recalled),
            )?;

            tx.commit().map_err(sqlite_err)?;
            let arc = Arc::new(envelope);
            let _ = bus.send(Arc::clone(&arc));
            Ok(arc)
        })
        .await
    }

    /// 返回迄今签发的最大全局 `seq_id`（尚无事件时为 0）。
    pub async fn latest_seq_id(&self) -> Result<u64> {
        self.exec(|conn, _| query_latest_seq_id(conn)).await
    }

    /// 查询 `seq_id` 严格大于 `since_seq` 的已持久化事件，按 `seq_id` 升序返回。
    pub async fn query_events_after(
        &self,
        account_id: Option<&str>,
        since_seq: u64,
        limit: usize,
        include_backfill: bool,
    ) -> Result<Vec<EventEnvelope>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let account_id = account_id.map(str::to_owned);
        let limit = limit.clamp(1, 1000) as i64;
        let since_seq_i64 = i64::try_from(since_seq).unwrap_or(i64::MAX);

        self.exec(move |conn, _| {
            let mut sql = String::from("SELECT envelope_json FROM events WHERE seq_id > ?");
            let mut values = vec![SqlValue::Integer(since_seq_i64)];

            if let Some(aid) = account_id {
                sql.push_str(" AND account_id = ?");
                values.push(SqlValue::Text(aid));
            }
            if !include_backfill {
                sql.push_str(" AND delivery_mode != 'backfill'");
            }
            sql.push_str(" ORDER BY seq_id ASC LIMIT ?");
            values.push(SqlValue::Integer(limit));

            let mut stmt = conn.prepare(&sql).map_err(sqlite_err)?;
            let rows = stmt
                .query_map(params_from_iter(values), |row| row.get::<_, String>(0))
                .map_err(sqlite_err)?;
            let mut events = Vec::new();
            for row in rows {
                let raw = row.map_err(sqlite_err)?;
                let env: EventEnvelope = serde_json::from_str(&raw).map_err(|err| {
                    LarkPortError::Internal(format!("数据库中的 EventEnvelope JSON 已损坏: {err}"))
                })?;
                events.push(env);
            }
            Ok(events)
        })
        .await
    }

    /// 查询用于历史回放的事件（支持 `--last N` 或 `--since <seq>`），始终按 `seq_id` 升序返回。
    pub async fn replay_events(&self, query: EventReplayQuery) -> Result<EventReplayResponse> {
        self.exec(move |conn, _| {
            let limit = query.limit.unwrap_or(50).clamp(1, 1000) as i64;
            let mut sql = String::from("SELECT envelope_json FROM events WHERE 1=1");
            let mut values: Vec<SqlValue> = Vec::new();

            if let Some(ref aid) = query.account {
                sql.push_str(" AND account_id = ?");
                values.push(SqlValue::Text(aid.clone()));
            }
            if let Some(ref cid) = query.chat_id {
                sql.push_str(" AND chat_id = ?");
                values.push(SqlValue::Text(cid.clone()));
            }
            if let Some(since_seq) = query.since_seq {
                sql.push_str(" AND seq_id > ?");
                values.push(SqlValue::Integer(
                    i64::try_from(since_seq).unwrap_or(i64::MAX),
                ));
            }
            if let Some(since_ts) = query.since_ts {
                sql.push_str(" AND created_at >= ?");
                values.push(SqlValue::Integer(since_ts.timestamp_millis()));
            }
            if let Some(until_ts) = query.until_ts {
                sql.push_str(" AND created_at <= ?");
                values.push(SqlValue::Integer(until_ts.timestamp_millis()));
            }

            let fetch_desc = query.since_seq.is_none();
            if fetch_desc {
                sql.push_str(" ORDER BY seq_id DESC LIMIT ?");
            } else {
                sql.push_str(" ORDER BY seq_id ASC LIMIT ?");
            }
            values.push(SqlValue::Integer(limit));

            let mut stmt = conn.prepare(&sql).map_err(sqlite_err)?;
            let rows = stmt
                .query_map(params_from_iter(values), |row| row.get::<_, String>(0))
                .map_err(sqlite_err)?;
            let mut events = Vec::new();
            for row in rows {
                let raw = row.map_err(sqlite_err)?;
                let env: EventEnvelope = serde_json::from_str(&raw).map_err(|err| {
                    LarkPortError::Internal(format!("数据库中的 EventEnvelope JSON 已损坏: {err}"))
                })?;
                events.push(env);
            }
            if fetch_desc {
                events.reverse();
            }

            let latest_seq_id = query_latest_seq_id(conn)?;
            Ok(EventReplayResponse {
                events,
                latest_seq_id,
            })
        })
        .await
    }

    /// 按消息 ID 查询单条已归档消息（可按 `account_id` 限定范围）。
    pub async fn get_message(
        &self,
        account_id: Option<&str>,
        msg_id: &str,
    ) -> Result<Option<(String, NormalizedMessage)>> {
        let account_id = account_id.map(str::to_owned);
        let msg_id = msg_id.to_owned();
        self.exec(move |conn, _| {
            let row: Option<(String, String)> = if let Some(aid) = account_id {
                conn.query_row(
                    "SELECT account_id, payload_json FROM messages WHERE account_id = ?1 AND msg_id = ?2",
                    params![aid, msg_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(sqlite_err)?
            } else {
                conn.query_row(
                    "SELECT account_id, payload_json FROM messages WHERE msg_id = ?1 ORDER BY ingested_at DESC LIMIT 1",
                    params![msg_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(sqlite_err)?
            };

            match row {
                Some((aid, raw)) => {
                    let msg: NormalizedMessage = serde_json::from_str(&raw).map_err(|err| {
                        LarkPortError::Internal(format!(
                            "数据库中的 NormalizedMessage JSON 已损坏: {err}"
                        ))
                    })?;
                    Ok(Some((aid, msg)))
                }
                None => Ok(None),
            }
        })
        .await
    }

    /// 按时间先后顺序（从旧到新）分页读取已归档的会话消息，返回 `(messages, has_more)`。
    pub async fn get_chat_messages(
        &self,
        account_id: Option<&str>,
        chat_id: &str,
        before_position: Option<i64>,
        limit: usize,
    ) -> Result<(Vec<NormalizedMessage>, bool)> {
        let account_id = account_id.map(str::to_owned);
        let chat_id = chat_id.to_owned();
        let limit = limit.clamp(1, 200);
        let fetch_limit = (limit + 1) as i64;

        self.exec(move |conn, _| {
            let mut sql = String::from("SELECT payload_json FROM messages WHERE chat_id = ?");
            let mut values = vec![SqlValue::Text(chat_id)];

            if let Some(aid) = account_id {
                sql.push_str(" AND account_id = ?");
                values.push(SqlValue::Text(aid));
            }
            if let Some(bp) = before_position {
                sql.push_str(" AND position IS NOT NULL AND position < ?");
                values.push(SqlValue::Integer(bp));
            }
            sql.push_str(" ORDER BY COALESCE(position, 0) DESC, created_at DESC LIMIT ?");
            values.push(SqlValue::Integer(fetch_limit));

            let mut stmt = conn.prepare(&sql).map_err(sqlite_err)?;
            let rows = stmt
                .query_map(params_from_iter(values), |row| row.get::<_, String>(0))
                .map_err(sqlite_err)?;
            let mut msgs = Vec::new();
            for row in rows {
                let raw = row.map_err(sqlite_err)?;
                let msg: NormalizedMessage = serde_json::from_str(&raw).map_err(|err| {
                    LarkPortError::Internal(format!(
                        "数据库中的 NormalizedMessage JSON 已损坏: {err}"
                    ))
                })?;
                msgs.push(msg);
            }

            let has_more = msgs.len() > limit;
            if has_more {
                msgs.truncate(limit);
            }
            msgs.reverse();
            Ok((msgs, has_more))
        })
        .await
    }

    /// 清理早于 `event_retention_days` 天的 `events` 以及超过 24 小时的 `outbound_fingerprints`。
    ///
    /// 返回 `(deleted_events, deleted_fingerprints)`。
    pub async fn prune_retention(
        &self,
        event_retention_days: u32,
        now_ms: i64,
    ) -> Result<(usize, usize)> {
        self.exec(move |conn, _| {
            let tx = conn.transaction().map_err(sqlite_err)?;
            let deleted_events = if event_retention_days > 0 {
                let cutoff = now_ms.saturating_sub(i64::from(event_retention_days) * 86_400_000);
                tx.execute("DELETE FROM events WHERE created_at < ?1", params![cutoff])
                    .map_err(sqlite_err)?
            } else {
                0
            };

            let fp_cutoff = now_ms.saturating_sub(86_400_000);
            let deleted_fps = tx
                .execute(
                    "DELETE FROM outbound_fingerprints WHERE created_at < ?1",
                    params![fp_cutoff],
                )
                .map_err(sqlite_err)?;

            tx.commit().map_err(sqlite_err)?;
            Ok((deleted_events, deleted_fps))
        })
        .await
    }
}

fn open_and_init_connection(db_path: &PathBuf) -> Result<Connection> {
    let conn = Connection::open(db_path).map_err(|err| {
        LarkPortError::Internal(format!(
            "打开 SQLite 数据库 '{}' 失败: {err}",
            db_path.display()
        ))
    })?;

    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )
    .map_err(sqlite_err)?;

    conn.execute_batch(SCHEMA_SQL).map_err(sqlite_err)?;
    // 旧库中已删除账号的残留归档无法证明身份，保留占用直到显式清库。
    let version: i64 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(sqlite_err)?;
    if version < 1 {
        let tx = conn.unchecked_transaction().map_err(sqlite_err)?;
        tx.execute_batch(
            "
            CREATE TABLE account_owners (account_id TEXT PRIMARY KEY, region TEXT, user_id TEXT);
            INSERT INTO account_owners SELECT account_id, region, user_id FROM accounts;
            INSERT OR IGNORE INTO account_owners(account_id)
                SELECT account_id FROM chats UNION SELECT account_id FROM messages
                UNION SELECT account_id FROM events UNION SELECT account_id FROM chatters
                UNION SELECT account_id FROM outbound_fingerprints;
            ALTER TABLE messages ADD COLUMN published INTEGER NOT NULL DEFAULT 0;
            UPDATE messages AS m SET published=1 WHERE EXISTS (
                SELECT 1 FROM events e WHERE e.account_id=m.account_id AND e.msg_id=m.msg_id
                AND e.event_type='message.received'
            );
            PRAGMA user_version=1;
        ",
        )
        .map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;
    }
    // 修复旧版本只落了撤回事件、消息归档仍为原文的记录。
    let mut query = conn.prepare(
        "SELECT e.account_id, e.msg_id FROM events e JOIN messages m
         ON m.account_id=e.account_id AND m.msg_id=e.msg_id
         WHERE e.event_type='message.recalled' AND json_extract(m.payload_json,'$.flags.recalled') IS NOT 1"
    ).map_err(sqlite_err)?;
    let pending = query
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .map_err(sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sqlite_err)?;
    drop(query);
    if !pending.is_empty() {
        let tx = conn.unchecked_transaction().map_err(sqlite_err)?;
        for (account_id, msg_id) in pending {
            mark_recalled(&tx, &account_id, &msg_id)?;
        }
        tx.commit().map_err(sqlite_err)?;
    }
    Ok(conn)
}

fn message_json_error(err: serde_json::Error) -> LarkPortError {
    LarkPortError::Internal(format!("读写消息快照失败：{err}"))
}

fn mark_recalled(conn: &Connection, account: &str, id: &str) -> Result<()> {
    let content = serde_json::to_string(&larkport_types::MessageContent::recalled())
        .map_err(message_json_error)?;
    conn.execute(
        "UPDATE messages SET at_me=0, text_summary='[消息已撤回]',
         payload_json=json_set(payload_json,'$.flags.recalled',json('true'),
             '$.flags.at_me',json('false'),'$.content',json(?3))
         WHERE account_id=?1 AND msg_id=?2",
        params![account, id, content],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

/// 撤回是终态，出站归属与消息同寿命。合并前先保留本次回显的发送标识。
fn merge_message(
    conn: &Connection,
    account: &str,
    msg: &mut NormalizedMessage,
    now: i64,
) -> Result<()> {
    let cid = msg.cid.take();
    let mut lookup = conn
        .prepare_cached(
            "SELECT payload_json, sent_by_larkport
         FROM messages WHERE account_id=?1 AND msg_id=?2",
        )
        .map_err(sqlite_err)?;
    let old = lookup
        .query_row(params![account, msg.msg_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
        })
        .optional()
        .map_err(sqlite_err)?;
    let mut sent = msg.flags.sent_by_larkport;
    if let Some((payload, was_sent)) = old {
        let stored: NormalizedMessage =
            serde_json::from_str(&payload).map_err(message_json_error)?;
        sent |= was_sent || stored.flags.sent_by_larkport;
        if stored.flags.recalled || (!msg.flags.recalled && stored.updated_at > msg.updated_at) {
            *msg = stored;
        } else {
            msg.position = msg.position.or(stored.position);
        }
    } else {
        // 有时撤回推送先于原消息到达。
        let mut recalled = conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM events
             WHERE account_id=?1 AND msg_id=?2 AND event_type='message.recalled')",
            )
            .map_err(sqlite_err)?;
        msg.flags.recalled |= recalled
            .query_row(params![account, msg.msg_id], |r| r.get::<_, bool>(0))
            .map_err(sqlite_err)?;
    }
    if msg.flags.recalled {
        msg.flags.at_me = false;
        msg.content = larkport_types::MessageContent::recalled();
    }
    msg.flags.sent_by_larkport = sent || conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM outbound_fingerprints WHERE account_id=?1 AND (msg_id=?2 OR cid=?3))",
        )
        .map_err(sqlite_err)?
        .query_row(params![account, msg.msg_id, cid], |r| r.get::<_, bool>(0))
        .map_err(sqlite_err)?;
    let json = serde_json::to_string(msg).map_err(message_json_error)?;
    let mut save = conn.prepare_cached(
        "INSERT INTO messages (account_id,msg_id,chat_id,position,sender_id,msg_type,scope,
        reply_anchor,root_id,parent_id,at_me,is_self,sent_by_larkport,text_summary,payload_json,created_at,ingested_at)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)
        ON CONFLICT(account_id,msg_id) DO UPDATE SET
        position=excluded.position, sender_id=excluded.sender_id, msg_type=excluded.msg_type,
        scope=excluded.scope, reply_anchor=excluded.reply_anchor, root_id=excluded.root_id,
        parent_id=excluded.parent_id, at_me=excluded.at_me, is_self=excluded.is_self,
        sent_by_larkport=excluded.sent_by_larkport, text_summary=excluded.text_summary,
        payload_json=excluded.payload_json WHERE messages.payload_json<>excluded.payload_json"
    ).map_err(sqlite_err)?;
    save.execute(params![
        account,
        msg.msg_id,
        msg.chat.chat_id,
        msg.position,
        msg.sender.user_id,
        message_type_to_str(msg.msg_type),
        thread_scope_to_str(msg.thread.scope),
        msg.thread.reply_anchor,
        msg.thread.root_id,
        msg.thread.parent_id,
        msg.flags.at_me,
        msg.sender.is_self,
        msg.flags.sent_by_larkport,
        msg.content.text,
        json,
        msg.created_at.timestamp_millis(),
        now
    ])
    .map_err(sqlite_err)?;
    Ok(())
}

fn insert_event_in_tx<F>(
    tx: &rusqlite::Transaction<'_>,
    account_id: &str,
    chat_id: Option<&str>,
    msg_id: Option<&str>,
    delivery_mode: DeliveryMode,
    created_at_ms: i64,
    build_envelope: F,
) -> Result<EventEnvelope>
where
    F: FnOnce(u64) -> EventEnvelope,
{
    let placeholder_event = build_envelope(0);
    let event_type = placeholder_event.event_type();
    let event_id = placeholder_event.event_id;
    let emitted_at = placeholder_event.emitted_at;

    tx.execute(
        "INSERT INTO events (event_id, event_type, account_id, chat_id, msg_id, delivery_mode, envelope_json, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, '', ?7)",
        params![
            event_id.to_string(),
            event_type.as_str(),
            account_id,
            chat_id,
            msg_id,
            delivery_mode_to_str(delivery_mode),
            created_at_ms,
        ],
    )
    .map_err(sqlite_err)?;

    let seq_id = tx.last_insert_rowid() as u64;
    let mut envelope = placeholder_event;
    envelope.seq_id = seq_id;
    envelope.event_id = event_id;
    envelope.emitted_at = emitted_at;

    let envelope_json = serde_json::to_string(&envelope)
        .map_err(|err| LarkPortError::Internal(format!("序列化 EventEnvelope 失败: {err}")))?;

    tx.execute(
        "UPDATE events SET envelope_json = ?1 WHERE seq_id = ?2",
        params![envelope_json, seq_id as i64],
    )
    .map_err(sqlite_err)?;

    Ok(envelope)
}

fn query_latest_seq_id(conn: &Connection) -> Result<u64> {
    let max_in_events: Option<i64> = conn
        .query_row("SELECT MAX(seq_id) FROM events", [], |row| row.get(0))
        .map_err(sqlite_err)?;
    if let Some(seq) = max_in_events {
        return Ok(seq.max(0) as u64);
    }

    let seq_from_sequence: Option<i64> = conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name = 'events'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(sqlite_err)?;
    Ok(seq_from_sequence.unwrap_or(0).max(0) as u64)
}

fn read_account_row(conn: &Connection, account_id: &str) -> Result<Option<AccountSummary>> {
    let row = conn
        .query_row(
            "SELECT account_id, region, user_id, user_name, status, last_error, updated_at
             FROM accounts WHERE account_id = ?1",
            params![account_id],
            map_account_row,
        )
        .optional()
        .map_err(sqlite_err)?;

    match row {
        Some(res) => Ok(Some(res?)),
        None => Ok(None),
    }
}

fn map_account_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<AccountSummary>> {
    let account_id: String = row.get(0)?;
    let region_str: String = row.get(1)?;
    let user_id: Option<String> = row.get(2)?;
    let user_name: Option<String> = row.get(3)?;
    let status_str: String = row.get(4)?;
    let last_error: Option<String> = row.get(5)?;
    let updated_at_ms: i64 = row.get(6)?;

    Ok((|| {
        let region = Region::from_str(&region_str)?;
        let status = AccountStatus::from_str(&status_str)?;
        let updated_at = DateTime::from_timestamp_millis(updated_at_ms).unwrap_or_else(Utc::now);
        Ok(AccountSummary {
            account_id,
            region,
            user_id,
            user_name,
            status,
            last_error,
            updated_at,
        })
    })())
}

fn upsert_chat_metadata_conn(
    conn: &Connection,
    account_id: &str,
    detail: &ChatDetail,
) -> Result<()> {
    conn.execute(
        "INSERT INTO chats (account_id, chat_id, chat_type, is_thread_chat, is_self_chat, name, last_position, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7)
         ON CONFLICT(account_id, chat_id) DO UPDATE SET
             chat_type = CASE WHEN excluded.chat_type != 'unknown' THEN excluded.chat_type ELSE chats.chat_type END,
             is_thread_chat = MAX(chats.is_thread_chat, excluded.is_thread_chat),
             is_self_chat = MAX(chats.is_self_chat, excluded.is_self_chat),
             name = COALESCE(excluded.name, chats.name),
             updated_at = MAX(chats.updated_at, excluded.updated_at)",
        params![
            account_id,
            detail.summary.chat_id,
            chat_type_to_str(detail.summary.chat_type),
            i32::from(detail.summary.is_thread_chat),
            i32::from(detail.summary.is_self_chat),
            detail.summary.name,
            detail.updated_at.timestamp_millis(),
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

fn map_chat_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, ChatDetail)> {
    let account_id: String = row.get(0)?;
    let chat_id: String = row.get(1)?;
    let chat_type_str: String = row.get(2)?;
    let is_thread_chat: i32 = row.get(3)?;
    let is_self_chat: i32 = row.get(4)?;
    let name: Option<String> = row.get(5)?;
    let last_position: i64 = row.get(6)?;
    let updated_at_ms: i64 = row.get(7)?;

    Ok((
        account_id,
        ChatDetail {
            summary: ChatSummary {
                chat_id,
                chat_type: parse_chat_type(&chat_type_str),
                is_thread_chat: is_thread_chat != 0,
                is_self_chat: is_self_chat != 0,
                name,
            },
            last_position,
            updated_at: DateTime::from_timestamp_millis(updated_at_ms).unwrap_or_else(Utc::now),
        },
    ))
}

fn sqlite_err(err: rusqlite::Error) -> LarkPortError {
    LarkPortError::Internal(format!("SQLite 错误: {err}"))
}

const fn chat_type_to_str(t: ChatType) -> &'static str {
    match t {
        ChatType::P2p => "p2p",
        ChatType::Group => "group",
        ChatType::TopicGroup => "topic_group",
        ChatType::Unknown => "unknown",
    }
}

fn parse_chat_type(s: &str) -> ChatType {
    match s {
        "p2p" => ChatType::P2p,
        "group" => ChatType::Group,
        "topic_group" => ChatType::TopicGroup,
        _ => ChatType::Unknown,
    }
}

const fn chatter_type_to_str(t: ChatterType) -> &'static str {
    match t {
        ChatterType::User => "user",
        ChatterType::Bot => "bot",
        ChatterType::Ai => "ai",
        ChatterType::Unknown => "unknown",
    }
}

fn parse_chatter_type(s: &str) -> ChatterType {
    match s {
        "user" => ChatterType::User,
        "bot" => ChatterType::Bot,
        "ai" => ChatterType::Ai,
        _ => ChatterType::Unknown,
    }
}

const fn message_type_to_str(t: MessageType) -> &'static str {
    match t {
        MessageType::Text => "text",
        MessageType::Post => "post",
        MessageType::Image => "image",
        MessageType::File => "file",
        MessageType::Media => "media",
        MessageType::Audio => "audio",
        MessageType::Sticker => "sticker",
        MessageType::Card => "card",
        MessageType::MergeForward => "merge_forward",
        MessageType::System => "system",
        MessageType::ShareChat => "share_chat",
        MessageType::ShareUser => "share_user",
        MessageType::Location => "location",
        MessageType::Unknown => "unknown",
    }
}

const fn thread_scope_to_str(s: ThreadScope) -> &'static str {
    match s {
        ThreadScope::Chat => "chat",
        ThreadScope::Topic => "topic",
    }
}

const fn delivery_mode_to_str(m: DeliveryMode) -> &'static str {
    match m {
        DeliveryMode::Realtime => "realtime",
        DeliveryMode::Backfill => "backfill",
        DeliveryMode::System => "system",
    }
}
