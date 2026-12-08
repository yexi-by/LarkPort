use std::collections::HashMap;
use std::fs;
use std::path::Path;

use larkport_types::{LarkPortError, Result};
use prost::Message as _;
use prost_reflect::{
    DeserializeOptions, DescriptorPool, DynamicMessage, MessageDescriptor, SerializeOptions,
};
use serde::{Deserialize, Serialize};

const EMBEDDED_DESCRIPTOR_BIN: &[u8] = include_bytes!("../../../proto/generated/descriptor.bin");
const EMBEDDED_CMD_MAP_JSON: &str = include_str!("../../../proto/generated/cmd_map.json");

/// Root schema of `proto/generated/cmd_map.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CmdMapFile {
    pub schema_version: u32,
    #[serde(default)]
    pub generator: String,
    #[serde(default = "default_descriptor_file")]
    pub descriptor_file: String,
    #[serde(default)]
    pub default_package: String,
    #[serde(default)]
    pub commands: Vec<CommandSpec>,
}

fn default_descriptor_file() -> String {
    "descriptor.bin".to_owned()
}

/// Metadata for a single IM Gateway / Frontier command in `cmd_map.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandSpec {
    pub cmd: i32,
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub direction: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub request_type: Option<String>,
    #[serde(default)]
    pub response_type: Option<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub source: String,
}

/// Dynamic Protobuf descriptor pool and command router backed by `prost-reflect`.
#[derive(Debug, Clone)]
pub struct DynamicRegistry {
    pool: DescriptorPool,
    commands: Vec<CommandSpec>,
    by_cmd: HashMap<i32, usize>,
    by_name_exact: HashMap<String, usize>,
    by_name_lower: HashMap<String, usize>,
}

impl DynamicRegistry {
    /// Loads the embedded `proto/generated/descriptor.bin` and `proto/generated/cmd_map.json`.
    pub fn load_embedded() -> Result<Self> {
        Self::load_from_bytes(EMBEDDED_DESCRIPTOR_BIN, EMBEDDED_CMD_MAP_JSON)
    }

    /// Loads `cmd_map.json` and its referenced binary descriptor file from `dir`.
    pub fn load_from_dir(dir: &Path) -> Result<Self> {
        let cmd_map_path = dir.join("cmd_map.json");
        let cmd_map_json = fs::read_to_string(&cmd_map_path).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "failed to read cmd_map.json from '{}': {err}",
                cmd_map_path.display()
            ))
        })?;
        let parsed: CmdMapFile = serde_json::from_str(&cmd_map_json).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "failed to parse cmd_map.json from '{}': {err}",
                cmd_map_path.display()
            ))
        })?;
        let descriptor_file = if parsed.descriptor_file.trim().is_empty() {
            "descriptor.bin"
        } else {
            parsed.descriptor_file.trim()
        };
        let descriptor_path = dir.join(descriptor_file);
        let descriptor_bytes = fs::read(&descriptor_path).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "failed to read descriptor from '{}': {err}",
                descriptor_path.display()
            ))
        })?;
        Self::from_parts(&descriptor_bytes, parsed)
    }

    /// Loads from explicit descriptor and command-map file paths.
    pub fn load_from_files(descriptor_path: &Path, cmd_map_path: &Path) -> Result<Self> {
        let descriptor_bytes = fs::read(descriptor_path).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "failed to read descriptor '{}': {err}",
                descriptor_path.display()
            ))
        })?;
        let cmd_map_json = fs::read_to_string(cmd_map_path).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "failed to read cmd_map '{}': {err}",
                cmd_map_path.display()
            ))
        })?;
        Self::load_from_bytes(&descriptor_bytes, &cmd_map_json)
    }

    /// Loads directly from raw `FileDescriptorSet` bytes and `cmd_map.json` text.
    pub fn load_from_bytes(descriptor_bytes: &[u8], cmd_map_json: &str) -> Result<Self> {
        let parsed: CmdMapFile = serde_json::from_str(cmd_map_json).map_err(|err| {
            LarkPortError::InvalidArgument(format!("invalid cmd_map JSON: {err}"))
        })?;
        Self::from_parts(descriptor_bytes, parsed)
    }

    fn from_parts(descriptor_bytes: &[u8], cmd_map: CmdMapFile) -> Result<Self> {
        // Validate wire FileDescriptorSet structure with prost-types as well before indexing.
        let _fds = prost_types::FileDescriptorSet::decode(descriptor_bytes).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "invalid FileDescriptorSet binary payload: {err}"
            ))
        })?;

        let pool = DescriptorPool::decode(descriptor_bytes).map_err(|err| {
            LarkPortError::InvalidArgument(format!(
                "failed to load prost-reflect DescriptorPool: {err}"
            ))
        })?;

        let mut by_cmd = HashMap::with_capacity(cmd_map.commands.len());
        let mut by_name_exact = HashMap::new();
        let mut by_name_lower = HashMap::new();

        for (idx, spec) in cmd_map.commands.iter().enumerate() {
            by_cmd.insert(spec.cmd, idx);

            let mut keys = Vec::with_capacity(spec.aliases.len() + 3);
            keys.push(spec.name.clone());
            keys.extend(spec.aliases.iter().cloned());
            if let Some(req) = &spec.request_type {
                let normalized = req.trim_start_matches('.');
                keys.push(normalized.to_owned());
                if let Some(short) = normalized.rsplit('.').next() {
                    keys.push(short.to_owned());
                }
            }

            for key in keys {
                let trimmed = key.trim();
                if trimmed.is_empty() {
                    continue;
                }
                by_name_exact.entry(trimmed.to_owned()).or_insert(idx);
                by_name_lower
                    .entry(trimmed.to_ascii_lowercase())
                    .or_insert(idx);
            }
        }

        Ok(Self {
            pool,
            commands: cmd_map.commands,
            by_cmd,
            by_name_exact,
            by_name_lower,
        })
    }

    /// Returns the underlying `prost-reflect` descriptor pool.
    #[must_use]
    pub fn pool(&self) -> &DescriptorPool {
        &self.pool
    }

    /// Returns all registered commands.
    #[must_use]
    pub fn commands(&self) -> &[CommandSpec] {
        &self.commands
    }

    /// Resolves a command by numeric command ID, canonical name, alias (e.g.
    /// `chats.PullChatMembersRequest`), or fully qualified request type name.
    pub fn resolve_command(&self, cmd_or_name: &str) -> Result<CommandSpec> {
        let query = cmd_or_name.trim();
        if query.is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "command identifier must not be empty".to_owned(),
            ));
        }

        if let Ok(num) = query.parse::<i32>()
            && let Some(&idx) = self.by_cmd.get(&num)
        {
            return Ok(self.commands[idx].clone());
        }

        let normalized = query.trim_start_matches('.');
        if let Some(&idx) = self.by_name_exact.get(normalized) {
            return Ok(self.commands[idx].clone());
        }
        if let Some(&idx) = self.by_name_lower.get(&normalized.to_ascii_lowercase()) {
            return Ok(self.commands[idx].clone());
        }

        Err(LarkPortError::InvalidArgument(format!(
            "unknown IM gateway command '{query}'"
        )))
    }

    /// Encodes a JSON request payload for `cmd_or_name` into `(cmd_id, protobuf_bytes)`.
    pub fn encode_json_request(
        &self,
        cmd_or_name: &str,
        payload: &serde_json::Value,
    ) -> Result<(i32, Vec<u8>)> {
        let spec = self.resolve_command(cmd_or_name)?;
        let Some(request_type) = spec.request_type.as_deref() else {
            if payload.is_null() || payload.as_object().is_some_and(serde_json::Map::is_empty) {
                return Ok((spec.cmd, Vec::new()));
            }
            return Err(LarkPortError::InvalidArgument(format!(
                "command '{}' (cmd={}) does not define a request_type",
                spec.name, spec.cmd
            )));
        };

        let bytes = self.encode_json_by_type(request_type, payload)?;
        Ok((spec.cmd, bytes))
    }

    /// Decodes raw Protobuf response bytes for `cmd_or_name` into a `serde_json::Value`.
    pub fn decode_json_response(
        &self,
        cmd_or_name: &str,
        bytes: &[u8],
    ) -> Result<serde_json::Value> {
        let spec = self.resolve_command(cmd_or_name)?;
        let Some(response_type) = spec.response_type.as_deref() else {
            if bytes.is_empty() {
                return Ok(serde_json::json!({}));
            }
            return Err(LarkPortError::InvalidArgument(format!(
                "command '{}' (cmd={}) has no response_type for {} response bytes",
                spec.name,
                spec.cmd,
                bytes.len()
            )));
        };

        self.decode_json_by_type(response_type, bytes)
    }

    /// Encodes a JSON value into Protobuf bytes for an arbitrary message type name in the pool.
    pub fn encode_json_by_type(
        &self,
        message_type: &str,
        payload: &serde_json::Value,
    ) -> Result<Vec<u8>> {
        let desc = self.message_descriptor(message_type)?;
        let normalized_value = if payload.is_null() {
            serde_json::Value::Object(serde_json::Map::new())
        } else {
            payload.clone()
        };
        let options = DeserializeOptions::new().deny_unknown_fields(false);
        let dynamic = DynamicMessage::deserialize_with_options(desc, normalized_value, &options)
            .map_err(|err| {
                LarkPortError::InvalidArgument(format!(
                    "failed to encode JSON for '{message_type}': {err}"
                ))
            })?;
        Ok(dynamic.encode_to_vec())
    }

    /// Decodes Protobuf bytes into JSON for an arbitrary message type name in the pool.
    pub fn decode_json_by_type(
        &self,
        message_type: &str,
        bytes: &[u8],
    ) -> Result<serde_json::Value> {
        let desc = self.message_descriptor(message_type)?;
        let dynamic = DynamicMessage::decode(desc, bytes).map_err(|err| {
            LarkPortError::Upstream {
                message: format!("failed to decode protobuf response for '{message_type}': {err}"),
                retryable: false,
            }
        })?;
        let options = SerializeOptions::new()
            .stringify_64_bit_integers(false)
            .use_proto_field_name(false)
            .skip_default_fields(true);
        dynamic
            .serialize_with_options(serde_json::value::Serializer, &options)
            .map_err(|err| {
                LarkPortError::Internal(format!(
                    "failed to serialize decoded '{message_type}' to JSON: {err}"
                ))
            })
    }

    fn message_descriptor(&self, message_type: &str) -> Result<MessageDescriptor> {
        let fqn = message_type.trim().trim_start_matches('.');
        self.pool.get_message_by_name(fqn).ok_or_else(|| {
            LarkPortError::InvalidArgument(format!(
                "protobuf message descriptor '{fqn}' not found in DescriptorPool"
            ))
        })
    }
}
