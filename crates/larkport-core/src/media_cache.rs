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

/// Disk-backed LRU + TTL cache for downloaded media files under `<data_dir>/media_cache/`.
#[derive(Debug, Clone)]
pub struct MediaCache {
    inner: Arc<MediaCacheInner>,
}

impl MediaCache {
    /// Opens a media cache with MB / hours limits from `StorageSection`.
    pub fn open(dir: impl Into<PathBuf>, max_mb: u64, ttl_hours: u64) -> Result<Self> {
        let max_bytes = max_mb.saturating_mul(1024 * 1024);
        let ttl = Duration::from_secs(ttl_hours.saturating_mul(3600));
        Self::open_with_limits(dir, max_bytes, ttl)
    }

    /// Opens a media cache with exact byte and TTL limits (handy for deterministic tests).
    pub fn open_with_limits(
        dir: impl Into<PathBuf>,
        max_bytes: u64,
        ttl: Duration,
    ) -> Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir).map_err(|err| {
            LarkPortError::Internal(format!(
                "failed to create media cache dir '{}': {err}",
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

    /// Returns the cache directory path.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    /// Looks up cached media using the current wall clock.
    pub async fn get(&self, query: &MediaDownloadQuery) -> Result<Option<MediaDownloadData>> {
        self.get_at(query, Utc::now().timestamp_millis()).await
    }

    /// Looks up cached media at a specific millisecond timestamp (for deterministic TTL tests).
    pub async fn get_at(
        &self,
        query: &MediaDownloadQuery,
        now_ms: i64,
    ) -> Result<Option<MediaDownloadData>> {
        let inner = Arc::clone(&self.inner);
        let key = make_cache_key(query);
        task::spawn_blocking(move || get_sync(&inner, &key, now_ms))
            .await
            .map_err(|err| LarkPortError::Internal(format!("media cache get task failed: {err}")))?
    }

    /// Stores downloaded media into the cache using the current wall clock.
    pub async fn put(&self, query: &MediaDownloadQuery, data: &MediaDownloadData) -> Result<()> {
        self.put_at(query, data.clone(), Utc::now().timestamp_millis())
            .await
    }

    /// Stores downloaded media at a specific millisecond timestamp.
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
            .map_err(|err| LarkPortError::Internal(format!("media cache put task failed: {err}")))?
    }

    /// Prunes all TTL-expired entries from disk and memory. Returns count removed.
    pub async fn prune_expired(&self) -> Result<usize> {
        self.prune_expired_at(Utc::now().timestamp_millis()).await
    }

    /// Prunes entries expired at `now_ms`. Returns count removed.
    pub async fn prune_expired_at(&self, now_ms: i64) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        task::spawn_blocking(move || {
            let mut guard = inner
                .index
                .lock()
                .map_err(|_| LarkPortError::Internal("media cache mutex poisoned".to_owned()))?;
            Ok(prune_expired_locked(
                &inner.dir,
                &mut guard,
                inner.ttl_ms,
                now_ms,
            ))
        })
        .await
        .map_err(|err| LarkPortError::Internal(format!("media cache prune task failed: {err}")))?
    }

    /// Purges all cached media belonging to `account_id`.
    pub async fn purge_account(&self, account_id: &str) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        let account_id = account_id.to_owned();
        task::spawn_blocking(move || {
            let mut guard = inner
                .index
                .lock()
                .map_err(|_| LarkPortError::Internal("media cache mutex poisoned".to_owned()))?;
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
        .map_err(|err| LarkPortError::Internal(format!("media cache purge task failed: {err}")))?
    }

    /// Returns current total cached bytes and entry count (useful for diagnostics/tests).
    pub async fn stats(&self) -> Result<(usize, u64)> {
        let inner = Arc::clone(&self.inner);
        task::spawn_blocking(move || {
            let guard = inner
                .index
                .lock()
                .map_err(|_| LarkPortError::Internal("media cache mutex poisoned".to_owned()))?;
            Ok((guard.entries.len(), guard.total_bytes))
        })
        .await
        .map_err(|err| LarkPortError::Internal(format!("media cache stats task failed: {err}")))?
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
        .map_err(|_| LarkPortError::Internal("media cache mutex poisoned".to_owned()))?;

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
        let entry_mut = guard.entries.get_mut(key).expect("entry checked above");
        entry_mut.meta.last_accessed_ms = now_ms;
        entry_mut.meta.access_seq = next_seq;
        entry_mut.meta.clone()
    };

    // Best-effort metadata persistence for cross-restart LRU accuracy.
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
        .map_err(|_| LarkPortError::Internal("media cache mutex poisoned".to_owned()))?;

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
        LarkPortError::Internal(format!("failed to serialize media cache meta: {err}"))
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
            "failed to read media cache dir '{}': {err}",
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

/// Computes a deterministic 128-bit hex filename stem from two independent FNV-1a passes.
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
