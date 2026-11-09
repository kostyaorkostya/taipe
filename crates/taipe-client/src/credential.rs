use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use taipe_wire::noise::KEY_LEN;
use zeroize::Zeroizing;

/// An identity's private key and the server's public key, which the client
/// pins.
pub struct Credential {
    pub private_key: Zeroizing<[u8; KEY_LEN]>,
    pub server_key: [u8; KEY_LEN],
}

#[derive(Debug, thiserror::Error)]
pub enum CredentialError {
    #[error("cannot read the credential {}: {source}", path.display())]
    Read { path: PathBuf, source: io::Error },
    #[error("{} is not a credential: {source}", path.display())]
    Json {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("{}: {field} is not 64 hex digits", path.display())]
    Key { path: PathBuf, field: &'static str },
}

/// The fields of what `taipe-server admin identity issue` prints that a
/// client needs. Borrowed, so that the private key's digits stay in the
/// buffer that is wiped.
#[derive(Deserialize)]
struct Issued<'a> {
    private_key: &'a str,
    server_key: &'a str,
}

impl Credential {
    /// Reads a credential as `taipe-server admin identity issue` prints it.
    ///
    /// # Errors
    ///
    /// Returns [`CredentialError`] if the file cannot be read, is not that
    /// JSON, or holds a key that is not 64 hex digits.
    pub fn load(path: &Path) -> Result<Self, CredentialError> {
        let bytes = Zeroizing::new(fs::read(path).map_err(|source| CredentialError::Read {
            path: path.to_owned(),
            source,
        })?);
        let issued: Issued<'_> =
            serde_json::from_slice(&bytes).map_err(|source| CredentialError::Json {
                path: path.to_owned(),
                source,
            })?;
        let key = |field, hex| {
            parse_key(hex).ok_or_else(|| CredentialError::Key {
                path: path.to_owned(),
                field,
            })
        };
        Ok(Self {
            private_key: Zeroizing::new(*key("private_key", issued.private_key)?),
            server_key: *key("server_key", issued.server_key)?,
        })
    }
}

fn parse_key(hex: &str) -> Option<Zeroizing<[u8; KEY_LEN]>> {
    if hex.len() != KEY_LEN * 2 || !hex.bytes().all(|digit| digit.is_ascii_hexdigit()) {
        return None;
    }
    let mut key = Zeroizing::new([0; KEY_LEN]);
    for (byte, at) in key.iter_mut().zip((0..hex.len()).step_by(2)) {
        *byte = u8::from_str_radix(&hex[at..at + 2], 16).ok()?;
    }
    Some(key)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    fn load(json: &str) -> Result<Credential, CredentialError> {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(json.as_bytes()).unwrap();
        Credential::load(file.path())
    }

    #[test]
    fn reads_what_issue_prints() {
        let credential = load(&format!(
            r#"{{"identity":{{"id":"00","name":"cli"}},"private_key":"{}","server_key":"{}"}}"#,
            "0a".repeat(32),
            "B0".repeat(32),
        ))
        .unwrap();
        assert_eq!(*credential.private_key, [0x0a; 32]);
        assert_eq!(credential.server_key, [0xb0; 32]);
    }

    #[test]
    fn refuses_a_key_that_is_not_64_hex_digits() {
        for bad in [
            "0a".repeat(31),
            "0a".repeat(33),
            format!("{}zz", "0a".repeat(31)),
        ] {
            let json = format!(
                r#"{{"private_key":"{}","server_key":"{bad}"}}"#,
                "0a".repeat(32)
            );
            assert!(matches!(
                load(&json),
                Err(CredentialError::Key {
                    field: "server_key",
                    ..
                })
            ));
        }
    }

    #[test]
    fn refuses_json_without_the_keys() {
        assert!(matches!(
            load(r#"{"server_key":"00"}"#),
            Err(CredentialError::Json { .. })
        ));
    }
}
