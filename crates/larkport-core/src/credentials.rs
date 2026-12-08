use std::fmt;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use larkport_types::{AccountCredentials, LarkPortError, Result, ServerConfig};
use rand::Rng;
use uuid::Uuid;

const MAGIC: &[u8; 4] = b"LPCR";
const FORMAT_VERSION: u8 = 1;
const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
const HEADER_LEN: usize = MAGIC.len() + 1 + NONCE_LEN;

/// 校验账号别名格式，确保可安全用作目录名与标识符。
pub fn validate_account_id(account_id: &str) -> Result<()> {
    let trimmed = account_id.trim();
    if trimmed.is_empty() || trimmed != account_id {
        return Err(LarkPortError::InvalidArgument(
            "account_id 不能为空，且不能包含首尾空白字符".to_owned(),
        ));
    }
    if account_id.len() > 64 {
        return Err(LarkPortError::InvalidArgument(
            "account_id 长度不能超过 64 个字符".to_owned(),
        ));
    }
    if account_id.starts_with('.')
        || !account_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(LarkPortError::InvalidArgument(format!(
            "account_id '{account_id}' 无效：仅允许 ASCII 字母、数字、'-'、'_'、'.'，且不能以 '.' 开头"
        )));
    }
    Ok(())
}

/// 基于 ChaCha20-Poly1305 AEAD 的落盘加密凭证存储。
///
/// 目录结构：
/// - `<data_dir>/master.key`（未通过环境变量或配置指定时自动生成的 32 字节十六进制主密钥）
/// - `<data_dir>/accounts/<account_id>/credentials.enc`（通过临时文件原子重命名写入）
#[derive(Clone)]
pub struct CredentialStore {
    data_dir: PathBuf,
    master_key: [u8; 32],
}

impl fmt::Debug for CredentialStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CredentialStore")
            .field("data_dir", &self.data_dir)
            .field("master_key", &"<已脱敏>")
            .finish()
    }
}

impl CredentialStore {
    /// 使用 [`ServerConfig::resolve_master_key`] 打开 [`CredentialStore`]。
    ///
    /// 若环境变量和配置均未指定主密钥，则加载 `<data_dir>/master.key`，
    /// 不存在时自动生成并持久化新的 32 字节随机主密钥。
    pub fn open(config: &ServerConfig) -> Result<Self> {
        let explicit_key = config.resolve_master_key()?;
        Self::from_data_dir(&config.server.data_dir, explicit_key)
    }

    /// 以 `data_dir` 为根目录打开 [`CredentialStore`]，可选传入显式 32 字节主密钥。
    pub fn from_data_dir(
        data_dir: impl Into<PathBuf>,
        explicit_key: Option<[u8; 32]>,
    ) -> Result<Self> {
        let data_dir = data_dir.into();
        let accounts_dir = data_dir.join("accounts");
        fs::create_dir_all(&accounts_dir).map_err(|err| {
            LarkPortError::Internal(format!(
                "创建账号目录 '{}' 失败: {err}",
                accounts_dir.display()
            ))
        })?;

        let master_key = match explicit_key {
            Some(key) => key,
            None => load_or_generate_master_key(&data_dir.join("master.key"))?,
        };

        Ok(Self {
            data_dir,
            master_key,
        })
    }

    /// 返回自动管理的主密钥文件路径。
    #[must_use]
    pub fn master_key_path(&self) -> PathBuf {
        self.data_dir.join("master.key")
    }

    /// 返回指定 `account_id` 的加密凭证文件路径。
    pub fn credentials_path(&self, account_id: &str) -> Result<PathBuf> {
        validate_account_id(account_id)?;
        Ok(self
            .data_dir
            .join("accounts")
            .join(account_id)
            .join("credentials.enc"))
    }

    /// 加密并原子持久化 `account_id` 的凭证 `creds`。
    pub fn save(&self, account_id: &str, creds: &AccountCredentials) -> Result<()> {
        let path = self.credentials_path(account_id)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                LarkPortError::Internal(format!(
                    "创建凭证目录 '{}' 失败: {err}",
                    parent.display()
                ))
            })?;
        }

        let plaintext = serde_json::to_vec(creds).map_err(|err| {
            LarkPortError::Internal(format!("序列化凭证失败: {err}"))
        })?;

        let mut nonce_bytes = [0u8; NONCE_LEN];
        rand::rng().fill_bytes(&mut nonce_bytes);

        let key = Key::from(self.master_key);
        let cipher = ChaCha20Poly1305::new(&key);
        let nonce = Nonce::from(nonce_bytes);
        let ciphertext = cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: &plaintext,
                    aad: account_id.as_bytes(),
                },
            )
            .map_err(|err| {
                LarkPortError::Internal(format!("加密凭证失败: {err}"))
            })?;

        let mut blob = Vec::with_capacity(HEADER_LEN + ciphertext.len());
        blob.extend_from_slice(MAGIC);
        blob.push(FORMAT_VERSION);
        blob.extend_from_slice(&nonce_bytes);
        blob.extend_from_slice(&ciphertext);

        atomic_write(&path, &blob, true)
    }

    /// 加载并解密 `account_id` 的已存凭证。
    ///
    /// 若该账号尚无凭证文件，返回 `Ok(None)`。
    pub fn load(&self, account_id: &str) -> Result<Option<AccountCredentials>> {
        let path = self.credentials_path(account_id)?;
        let blob = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                return Err(LarkPortError::Internal(format!(
                    "读取凭证文件 '{}' 失败: {err}",
                    path.display()
                )));
            }
        };

        if blob.len() < HEADER_LEN + TAG_LEN {
            return Err(LarkPortError::Internal(format!(
                "凭证文件 '{}' 已损坏：数据被截断",
                path.display()
            )));
        }
        if &blob[..4] != MAGIC {
            return Err(LarkPortError::Internal(format!(
                "凭证文件 '{}' 已损坏：文件头魔数无效",
                path.display()
            )));
        }
        if blob[4] != FORMAT_VERSION {
            return Err(LarkPortError::Internal(format!(
                "凭证文件 '{}' 格式版本 {} 不受支持",
                path.display(),
                blob[4]
            )));
        }

        let mut nonce_bytes = [0u8; NONCE_LEN];
        nonce_bytes.copy_from_slice(&blob[5..HEADER_LEN]);
        let ciphertext = &blob[HEADER_LEN..];

        let key = Key::from(self.master_key);
        let cipher = ChaCha20Poly1305::new(&key);
        let nonce = Nonce::from(nonce_bytes);
        let plaintext = cipher
            .decrypt(
                &nonce,
                Payload {
                    msg: ciphertext,
                    aad: account_id.as_bytes(),
                },
            )
            .map_err(|_| {
                LarkPortError::Internal(format!(
                    "解密账号 '{account_id}' 的凭证失败（主密钥不匹配或文件被篡改）"
                ))
            })?;

        let creds: AccountCredentials = serde_json::from_slice(&plaintext).map_err(|err| {
            LarkPortError::Internal(format!(
                "解析账号 '{account_id}' 的凭证 JSON 失败: {err}"
            ))
        })?;
        Ok(Some(creds))
    }

    /// 加载所有已保存的账号凭证，按 `account_id` 升序排列。
    pub fn load_all(&self) -> Result<Vec<(String, AccountCredentials)>> {
        let accounts_dir = self.data_dir.join("accounts");
        let entries = match fs::read_dir(&accounts_dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => {
                return Err(LarkPortError::Internal(format!(
                    "列出账号目录 '{}' 失败: {err}",
                    accounts_dir.display()
                )));
            }
        };

        let mut result = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|err| {
                LarkPortError::Internal(format!("读取账号目录项失败: {err}"))
            })?;
            let file_type = entry.file_type().map_err(|err| {
                LarkPortError::Internal(format!("检查账号目录项类型失败: {err}"))
            })?;
            if !file_type.is_dir() {
                continue;
            }
            let Some(account_id) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if validate_account_id(&account_id).is_err() {
                continue;
            }
            if let Some(creds) = self.load(&account_id)? {
                result.push((account_id, creds));
            }
        }

        result.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(result)
    }

    /// 删除 `account_id` 的已存凭证；若文件原本存在则返回 `true`。
    pub fn delete(&self, account_id: &str) -> Result<bool> {
        let path = self.credentials_path(account_id)?;
        let existed = match fs::remove_file(&path) {
            Ok(()) => true,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(err) => {
                return Err(LarkPortError::Internal(format!(
                    "删除凭证文件 '{}' 失败: {err}",
                    path.display()
                )));
            }
        };

        if let Some(parent) = path.parent() {
            // 尽量清理已变空的账号目录。
            let _ = fs::remove_dir(parent);
        }

        Ok(existed)
    }
}

fn load_or_generate_master_key(path: &Path) -> Result<[u8; 32]> {
    match fs::read_to_string(path) {
        Ok(raw) => {
            let decoded = hex::decode(raw.trim()).map_err(|err| {
                LarkPortError::Internal(format!(
                    "主密钥文件 '{}' 格式无效: {err}",
                    path.display()
                ))
            })?;
            decoded.try_into().map_err(|v: Vec<u8>| {
                LarkPortError::Internal(format!(
                    "主密钥文件 '{}' 长度无效：期望 32 字节，实际 {} 字节",
                    path.display(),
                    v.len()
                ))
            })
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let mut key = [0u8; 32];
            rand::rng().fill_bytes(&mut key);
            let encoded = format!("{}\n", hex::encode(key));
            atomic_write(path, encoded.as_bytes(), true)?;
            Ok(key)
        }
        Err(err) => Err(LarkPortError::Internal(format!(
            "读取主密钥文件 '{}' 失败: {err}",
            path.display()
        ))),
    }
}

pub(crate) fn atomic_write(path: &Path, content: &[u8], restrict_permissions: bool) -> Result<()> {
    let parent = path.parent().ok_or_else(|| {
        LarkPortError::Internal(format!("文件路径 '{}' 无效", path.display()))
    })?;
    fs::create_dir_all(parent).map_err(|err| {
        LarkPortError::Internal(format!(
            "创建父目录 '{}' 失败: {err}",
            parent.display()
        ))
    })?;

    let tmp_name = format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("larkport"),
        Uuid::new_v4()
    );
    let tmp_path = parent.join(tmp_name);

    let write_res = (|| -> std::io::Result<()> {
        let mut file = File::create(&tmp_path)?;
        #[cfg(unix)]
        if restrict_permissions {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        #[cfg(not(unix))]
        let _ = restrict_permissions;
        file.write_all(content)?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(LarkPortError::Internal(format!(
            "写入临时文件 '{}' 失败: {err}",
            tmp_path.display()
        )));
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(LarkPortError::Internal(format!(
            "将临时文件 '{}' 重命名为 '{}' 失败: {err}",
            tmp_path.display(),
            path.display()
        )));
    }

    Ok(())
}
