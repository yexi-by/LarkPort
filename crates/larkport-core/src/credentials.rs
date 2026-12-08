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

/// Validates an account alias so it is safe as a directory name and identifier.
pub fn validate_account_id(account_id: &str) -> Result<()> {
    let trimmed = account_id.trim();
    if trimmed.is_empty() || trimmed != account_id {
        return Err(LarkPortError::InvalidArgument(
            "account_id must not be empty or contain leading/trailing whitespace".to_owned(),
        ));
    }
    if account_id.len() > 64 {
        return Err(LarkPortError::InvalidArgument(
            "account_id must be at most 64 characters".to_owned(),
        ));
    }
    if account_id.starts_with('.')
        || !account_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(LarkPortError::InvalidArgument(format!(
            "invalid account_id '{account_id}': only ASCII letters, digits, '-', '_', '.' are allowed"
        )));
    }
    Ok(())
}

/// Encrypted-at-rest credential store backed by ChaCha20-Poly1305 AEAD.
///
/// Layout:
/// - `<data_dir>/master.key` (auto-generated 32-byte hex key if not configured via env/config)
/// - `<data_dir>/accounts/<account_id>/credentials.enc` (atomic temp-file rename)
#[derive(Clone)]
pub struct CredentialStore {
    data_dir: PathBuf,
    master_key: [u8; 32],
}

impl fmt::Debug for CredentialStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CredentialStore")
            .field("data_dir", &self.data_dir)
            .field("master_key", &"<redacted>")
            .finish()
    }
}

impl CredentialStore {
    /// Opens a [`CredentialStore`] using [`ServerConfig::resolve_master_key`].
    ///
    /// If no master key is configured in env or config, loads `<data_dir>/master.key`
    /// or generates and persists a new random 32-byte master key.
    pub fn open(config: &ServerConfig) -> Result<Self> {
        let explicit_key = config.resolve_master_key()?;
        Self::from_data_dir(&config.server.data_dir, explicit_key)
    }

    /// Opens a [`CredentialStore`] rooted at `data_dir` with an optional explicit 32-byte key.
    pub fn from_data_dir(
        data_dir: impl Into<PathBuf>,
        explicit_key: Option<[u8; 32]>,
    ) -> Result<Self> {
        let data_dir = data_dir.into();
        let accounts_dir = data_dir.join("accounts");
        fs::create_dir_all(&accounts_dir).map_err(|err| {
            LarkPortError::Internal(format!(
                "failed to create accounts directory '{}': {err}",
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

    /// Returns the path of the auto-managed master key file.
    #[must_use]
    pub fn master_key_path(&self) -> PathBuf {
        self.data_dir.join("master.key")
    }

    /// Returns the encrypted credential file path for `account_id`.
    pub fn credentials_path(&self, account_id: &str) -> Result<PathBuf> {
        validate_account_id(account_id)?;
        Ok(self
            .data_dir
            .join("accounts")
            .join(account_id)
            .join("credentials.enc"))
    }

    /// Encrypts and atomically persists `creds` for `account_id`.
    pub fn save(&self, account_id: &str, creds: &AccountCredentials) -> Result<()> {
        let path = self.credentials_path(account_id)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                LarkPortError::Internal(format!(
                    "failed to create credential directory '{}': {err}",
                    parent.display()
                ))
            })?;
        }

        let plaintext = serde_json::to_vec(creds).map_err(|err| {
            LarkPortError::Internal(format!("failed to serialize credentials: {err}"))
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
                LarkPortError::Internal(format!("failed to encrypt credentials: {err}"))
            })?;

        let mut blob = Vec::with_capacity(HEADER_LEN + ciphertext.len());
        blob.extend_from_slice(MAGIC);
        blob.push(FORMAT_VERSION);
        blob.extend_from_slice(&nonce_bytes);
        blob.extend_from_slice(&ciphertext);

        atomic_write(&path, &blob, true)
    }

    /// Loads and decrypts stored credentials for `account_id`.
    ///
    /// Returns `Ok(None)` if no credential file exists for this account.
    pub fn load(&self, account_id: &str) -> Result<Option<AccountCredentials>> {
        let path = self.credentials_path(account_id)?;
        let blob = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                return Err(LarkPortError::Internal(format!(
                    "failed to read credentials '{}': {err}",
                    path.display()
                )));
            }
        };

        if blob.len() < HEADER_LEN + TAG_LEN {
            return Err(LarkPortError::Internal(format!(
                "corrupted credential file '{}': truncated payload",
                path.display()
            )));
        }
        if &blob[..4] != MAGIC {
            return Err(LarkPortError::Internal(format!(
                "corrupted credential file '{}': invalid magic header",
                path.display()
            )));
        }
        if blob[4] != FORMAT_VERSION {
            return Err(LarkPortError::Internal(format!(
                "unsupported credential format version {} in '{}'",
                blob[4],
                path.display()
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
                    "failed to decrypt credentials for account '{account_id}' (wrong master key or tampered file)"
                ))
            })?;

        let creds: AccountCredentials = serde_json::from_slice(&plaintext).map_err(|err| {
            LarkPortError::Internal(format!(
                "failed to decode credentials JSON for account '{account_id}': {err}"
            ))
        })?;
        Ok(Some(creds))
    }

    /// Loads all saved account credentials sorted by `account_id`.
    pub fn load_all(&self) -> Result<Vec<(String, AccountCredentials)>> {
        let accounts_dir = self.data_dir.join("accounts");
        let entries = match fs::read_dir(&accounts_dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => {
                return Err(LarkPortError::Internal(format!(
                    "failed to list accounts directory '{}': {err}",
                    accounts_dir.display()
                )));
            }
        };

        let mut result = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|err| {
                LarkPortError::Internal(format!("failed to read accounts dir entry: {err}"))
            })?;
            let file_type = entry.file_type().map_err(|err| {
                LarkPortError::Internal(format!("failed to inspect accounts dir entry: {err}"))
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

    /// Deletes stored credentials for `account_id`. Returns `true` if a file existed.
    pub fn delete(&self, account_id: &str) -> Result<bool> {
        let path = self.credentials_path(account_id)?;
        let existed = match fs::remove_file(&path) {
            Ok(()) => true,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(err) => {
                return Err(LarkPortError::Internal(format!(
                    "failed to delete credentials '{}': {err}",
                    path.display()
                )));
            }
        };

        if let Some(parent) = path.parent() {
            // Best-effort cleanup of now-empty account directory.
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
                    "invalid master key file '{}': {err}",
                    path.display()
                ))
            })?;
            decoded.try_into().map_err(|v: Vec<u8>| {
                LarkPortError::Internal(format!(
                    "invalid master key length in '{}': expected 32 bytes, got {}",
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
            "failed to read master key '{}': {err}",
            path.display()
        ))),
    }
}

pub(crate) fn atomic_write(path: &Path, content: &[u8], restrict_permissions: bool) -> Result<()> {
    let parent = path.parent().ok_or_else(|| {
        LarkPortError::Internal(format!("invalid file path '{}'", path.display()))
    })?;
    fs::create_dir_all(parent).map_err(|err| {
        LarkPortError::Internal(format!(
            "failed to create parent directory '{}': {err}",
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
            "failed to write temp file '{}': {err}",
            tmp_path.display()
        )));
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(LarkPortError::Internal(format!(
            "failed to rename '{}' to '{}': {err}",
            tmp_path.display(),
            path.display()
        )));
    }

    Ok(())
}
