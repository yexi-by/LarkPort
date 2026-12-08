use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use larkport_types::{LarkPortError, MediaDownloadData, MediaDownloadQuery, Result};
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::credentials::atomic_write;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MediaCacheMeta {
    cache_key: String,
    account_id: String,
    filename: Option<String>,
    mime: String,
    size: u64,
    created_at_ms: i64,
    last_accessed_ms: i64,
    access_seq: u64,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    stem: String,
    meta: MediaCacheMeta,
}

#[derive(Debug, Default)]
struct CacheIndex {
    entries: HashMap<String, CacheEntry>,
    total_bytes: u64,
    next_seq: u64,
}

#[derive(Debug)]
struct MediaCacheInner {
    dir: PathBuf,
    max_bytes: u64,
    ttl_ms: i64,
    index: Mutex<CacheIndex>,
}

/// 位于 `<data_dir>/media_cache/` 的磁盘 LRU + TTL 媒体下载缓存。
#[derive(Debug, Clone)]
pub struct MediaCache {
    inner: Arc<MediaCacheInner>,
}

impl MediaCache {
    /// 按 `StorageSection` 中的 MB 与小时上限打开媒体缓存。
    pub fn open(dir: impl Into<PathBuf>, max_mb: u64, ttl_hours: u64) -> Result<Self> {
        let max_bytes = max_mb.saturating_mul(1024 * 1024);
        let ttl = Duration::from_secs(ttl_hours.saturating_mul(3600));
        Self::open_with_limits(dir, max_bytes, ttl)
    }

    /// 以精确字节数与 TTL 上限打开媒体缓存（便于确定性测试）。
    pub fn open_with_limits(
        dir: impl Into<PathBuf>,
        max_bytes: u64,
        ttl: Duration,
    ) -> Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir).map_err(|err| {
            LarkPortError::Internal(format!(
                "创建媒体缓存目录 '{}' 失败: {err}",
                dir.display()
            ))
        })?;

        let ttl_ms = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
        let now_ms = Utc::now().timestamp_millis();
        let mut index = load_existing_index(&dir)?;
        prune_expired_locked(&dir, &mut index, ttl_ms, now_ms);
        evict_lru_locked(&dir, &mut index, max_bytes, 0);

        Ok(Self {
            inner: Arc::new(MediaCacheInner {
                dir,
                max_bytes,
                ttl_ms,
                index: Mutex::new(index),
            }),
        })
    }

    /// 返回缓存目录路径。
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    /// 按当前系统时间查询缓存媒体。
    pub async fn get(&self, query: &MediaDownloadQuery) -> Result<Option<MediaDownloadData>> {
        self.get_at(query, Utc::now().timestamp_millis()).await
    }

    /// 按指定毫秒时间戳查询缓存媒体（用于确定性 TTL 测试）。
    pub async fn get_at(
        &self,
        query: &MediaDownloadQuery,
        now_ms: i64,
    ) -> Result<Option<MediaDownloadData>> {
        let inner = Arc::clone(&self.inner);
        let key = make_cache_key(query);
        task::spawn_blocking(move || get_sync(&inner, &key, now_ms))
            .await
            .map_err(|err| LarkPortError::Internal(format!("媒体缓存读取任务执行失败: {err}")))?
    }

    /// 按当前系统时间将已下载媒体写入缓存。
    pub async fn put(&self, query: &MediaDownloadQuery, data: &MediaDownloadData) -> Result<()> {
        self.put_at(query, data.clone(), Utc::now().timestamp_millis())
            .await
    }

    /// 按指定毫秒时间戳将已下载媒体写入缓存。
    pub async fn put_at(
        &self,
        query: &MediaDownloadQuery,
        data: MediaDownloadData,
        now_ms: i64,
    ) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let key = make_cache_key(query);
        let account_id = query.account_id.clone();
        task::spawn_blocking(move || put_sync(&inner, key, account_id, data, now_ms))
            .await
            .map_err(|err| LarkPortError::Internal(format!("媒体缓存写入任务执行失败: {err}")))?
    }

    /// 从磁盘与内存中清理所有超过 TTL 的过期条目，返回清理数量。
    pub async fn prune_expired(&self) -> Result<usize> {
        self.prune_expired_at(Utc::now().timestamp_millis()).await
    }

    /// 清理在 `now_ms` 时刻已过期的条目，返回清理数量。
    pub async fn prune_expired_at(&self, now_ms: i64) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        task::spawn_blocking(move || {
            let mut guard = inner
                .index
                .lock()
                .map_err(|_| LarkPortError::Internal("媒体缓存互斥锁已损坏".to_owned()))?;
            Ok(prune_expired_locked(
                &inner.dir,
                &mut guard,
                inner.ttl_ms,
                now_ms,
            ))
        })
        .await
        .map_err(|err| LarkPortError::Internal(format!("媒体缓存过期清理任务执行失败: {err}")))?
    }

    /// 清空指定 `account_id` 关联的所有缓存媒体。
    pub async fn purge_account(&self, account_id: &str) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        let account_id = account_id.to_owned();
        task::spawn_blocking(move || {
            let mut guard = inner
                .index
                .lock()
                .map_err(|_| LarkPortError::Internal("媒体缓存互斥锁已损坏".to_owned()))?;
            let keys: Vec<String> = guard
                .entries
                .iter()
                .filter(|(_, entry)| entry.meta.account_id == account_id)
                .map(|(k, _)| k.clone())
                .collect();
            let count = keys.len();
            for key in keys {
                if let Some(entry) = guard.entries.remove(&key) {
                    guard.total_bytes = guard.total_bytes.saturating_sub(entry.meta.size);
                    remove_entry_files(&inner.dir, &entry.stem);
                }
            }
            Ok(count)
        })
        .await
        .map_err(|err| LarkPortError::Internal(format!("媒体缓存账号清理任务执行失败: {err}")))?
    }

    /// 返回当前缓存条目数与总字节数（用于诊断与测试）。
    pub async fn stats(&self) -> Result<(usize, u64)> {
        let inner = Arc::clone(&self.inner);
        task::spawn_blocking(move || {
            let guard = inner
                .index
                .lock()
                .map_err(|_| LarkPortError::Internal("媒体缓存互斥锁已损坏".to_owned()))?;
            Ok((guard.entries.len(), guard.total_bytes))
        })
        .await
        .map_err(|err| LarkPortError::Internal(format!("媒体缓存统计任务执行失败: {err}")))?
    }
}

fn get_sync(
    inner: &MediaCacheInner,
    key: &str,
    now_ms: i64,
) -> Result<Option<MediaDownloadData>> {
    if inner.max_bytes == 0 || inner.ttl_ms <= 0 {
        return Ok(None);
    }

    let mut guard = inner
        .index
        .lock()
        .map_err(|_| LarkPortError::Internal("媒体缓存互斥锁已损坏".to_owned()))?;

    let Some(entry) = guard.entries.get(key) else {
        return Ok(None);
    };

    if now_ms.saturating_sub(entry.meta.created_at_ms) >= inner.ttl_ms {
        let removed = guard.entries.remove(key);
        if let Some(removed) = removed {
            guard.total_bytes = guard.total_bytes.saturating_sub(removed.meta.size);
            remove_entry_files(&inner.dir, &removed.stem);
        }
        return Ok(None);
    }

    let stem = entry.stem.clone();
    let data_path = data_file_path(&inner.dir, &stem);
    let raw = match fs::read(&data_path) {
        Ok(bytes) => bytes,
        Err(_) => {
            if let Some(removed) = guard.entries.remove(key) {
                guard.total_bytes = guard.total_bytes.saturating_sub(removed.meta.size);
                remove_entry_files(&inner.dir, &removed.stem);
            }
            return Ok(None);
        }
    };

    guard.next_seq = guard.next_seq.saturating_add(1);
    let next_seq = guard.next_seq;
    let updated_meta = {
        let entry_mut = guard.entries.get_mut(key).expect("上方已确认条目存在");
        entry_mut.meta.last_accessed_ms = now_ms;
        entry_mut.meta.access_seq = next_seq;
        entry_mut.meta.clone()
    };

    // 尽量持久化元数据，保证进程重启后 LRU 顺序依然准确。
    if let Ok(meta_json) = serde_json::to_vec(&updated_meta) {
        let _ = atomic_write(&meta_file_path(&inner.dir, &stem), &meta_json, false);
    }

    Ok(Some(MediaDownloadData {
        size: raw.len() as u64,
        bytes: Bytes::from(raw),
        filename: updated_meta.filename,
        mime: updated_meta.mime,
    }))
}

fn put_sync(
    inner: &MediaCacheInner,
    key: String,
    account_id: String,
    data: MediaDownloadData,
    now_ms: i64,
) -> Result<()> {
    let size = data.bytes.len() as u64;
    let mut guard = inner
        .index
        .lock()
        .map_err(|_| LarkPortError::Internal("媒体缓存互斥锁已损坏".to_owned()))?;

    if inner.max_bytes == 0 || inner.ttl_ms <= 0 || size > inner.max_bytes {
        if let Some(prev) = guard.entries.remove(&key) {
            guard.total_bytes = guard.total_bytes.saturating_sub(prev.meta.size);
            remove_entry_files(&inner.dir, &prev.stem);
        }
        return Ok(());
    }

    prune_expired_locked(&inner.dir, &mut guard, inner.ttl_ms, now_ms);

    if let Some(prev) = guard.entries.remove(&key) {
        guard.total_bytes = guard.total_bytes.saturating_sub(prev.meta.size);
        remove_entry_files(&inner.dir, &prev.stem);
    }

    evict_lru_locked(&inner.dir, &mut guard, inner.max_bytes, size);

    let stem = hash_key_to_stem(&key);
    guard.next_seq = guard.next_seq.saturating_add(1);
    let meta = MediaCacheMeta {
        cache_key: key.clone(),
        account_id,
        filename: data.filename,
        mime: data.mime,
        size,
        created_at_ms: now_ms,
        last_accessed_ms: now_ms,
        access_seq: guard.next_seq,
    };

    let meta_json = serde_json::to_vec(&meta).map_err(|err| {
        LarkPortError::Internal(format!("序列化媒体缓存元数据失败: {err}"))
    })?;

    atomic_write(&data_file_path(&inner.dir, &stem), &data.bytes, false)?;
    if let Err(err) = atomic_write(&meta_file_path(&inner.dir, &stem), &meta_json, false) {
        let _ = fs::remove_file(data_file_path(&inner.dir, &stem));
        return Err(err);
    }

    guard.total_bytes = guard.total_bytes.saturating_add(size);
    guard.entries.insert(key, CacheEntry { stem, meta });
    Ok(())
}

fn load_existing_index(dir: &Path) -> Result<CacheIndex> {
    let mut index = CacheIndex::default();
    let entries = fs::read_dir(dir).map_err(|err| {
        LarkPortError::Internal(format!(
            "读取媒体缓存目录 '{}' 失败: {err}",
            dir.display()
        ))
    })?;

    for entry in entries {
        let Ok(entry) = entry else { continue };
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".meta.json") else {
            continue;
        };

        let bin_path = data_file_path(dir, stem);
        let Ok(meta_bytes) = fs::read(&path) else {
            continue;
        };
        let Ok(meta) = serde_json::from_slice::<MediaCacheMeta>(&meta_bytes) else {
            let _ = fs::remove_file(&path);
            let _ = fs::remove_file(&bin_path);
            continue;
        };
        let Ok(bin_meta) = fs::metadata(&bin_path) else {
            let _ = fs::remove_file(&path);
            continue;
        };

        let mut normalized_meta = meta;
        normalized_meta.size = bin_meta.len();
        index.next_seq = index.next_seq.max(normalized_meta.access_seq);
        index.total_bytes = index.total_bytes.saturating_add(normalized_meta.size);
        index.entries.insert(
            normalized_meta.cache_key.clone(),
            CacheEntry {
                stem: stem.to_owned(),
                meta: normalized_meta,
            },
        );
    }

    Ok(index)
}

fn prune_expired_locked(dir: &Path, index: &mut CacheIndex, ttl_ms: i64, now_ms: i64) -> usize {
    let expired_keys: Vec<String> = index
        .entries
        .iter()
        .filter(|(_, entry)| now_ms.saturating_sub(entry.meta.created_at_ms) >= ttl_ms)
        .map(|(k, _)| k.clone())
        .collect();

    let count = expired_keys.len();
    for key in expired_keys {
        if let Some(removed) = index.entries.remove(&key) {
            index.total_bytes = index.total_bytes.saturating_sub(removed.meta.size);
            remove_entry_files(dir, &removed.stem);
        }
    }
    count
}

fn evict_lru_locked(dir: &Path, index: &mut CacheIndex, max_bytes: u64, incoming_bytes: u64) {
    if index.total_bytes.saturating_add(incoming_bytes) <= max_bytes {
        return;
    }

    let mut order: Vec<(String, i64, u64)> = index
        .entries
        .iter()
        .map(|(k, e)| (k.clone(), e.meta.last_accessed_ms, e.meta.access_seq))
        .collect();
    order.sort_by_key(|(_, ts, seq)| (*ts, *seq));

    for (key, _, _) in order {
        if index.total_bytes.saturating_add(incoming_bytes) <= max_bytes {
            break;
        }
        if let Some(removed) = index.entries.remove(&key) {
            index.total_bytes = index.total_bytes.saturating_sub(removed.meta.size);
            remove_entry_files(dir, &removed.stem);
        }
    }
}

fn remove_entry_files(dir: &Path, stem: &str) {
    let _ = fs::remove_file(data_file_path(dir, stem));
    let _ = fs::remove_file(meta_file_path(dir, stem));
}

fn data_file_path(dir: &Path, stem: &str) -> PathBuf {
    dir.join(format!("{stem}.bin"))
}

fn meta_file_path(dir: &Path, stem: &str) -> PathBuf {
    dir.join(format!("{stem}.meta.json"))
}

fn make_cache_key(query: &MediaDownloadQuery) -> String {
    format!(
        "{}\0{}\0{}\0{}",
        query.account_id, query.chat_id, query.msg_id, query.media_key
    )
}

/// 通过两次独立的 FNV-1a 哈希计算确定性的 128 位十六进制文件名前缀。
fn hash_key_to_stem(key: &str) -> String {
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
    let mut h2: u64 = 0x8422_2325_cbf2_9ce4;

    for &b in key.as_bytes() {
        h1 ^= u64::from(b);
        h1 = h1.wrapping_mul(FNV_PRIME);
    }
    for &b in key.as_bytes().iter().rev() {
        h2 ^= u64::from(b).wrapping_add(0x9e);
        h2 = h2.wrapping_mul(FNV_PRIME);
    }

    format!("{h1:016x}{h2:016x}")
}
