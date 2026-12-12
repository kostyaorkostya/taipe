//! The JSON form of what the server's commands print.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value};

/// Inserts `bytes` under `key` as a string if they are UTF-8, and otherwise
/// in base64 under `key` with the suffix `_base64`.
pub fn insert_bytes(json: &mut Map<String, Value>, key: &str, bytes: &[u8]) {
    match std::str::from_utf8(bytes) {
        Ok(text) => json.insert(key.into(), text.into()),
        Err(_) => json.insert(format!("{key}_base64"), STANDARD.encode(bytes).into()),
    };
}
