use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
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
}

/// The fields of what `taipe-server admin identity issue` prints that a
/// client needs.
#[derive(Deserialize)]
struct Issued {
    private_key: Key,
    server_key: Key,
}

/// A key as 64 hex digits. Its error never quotes the digits, which may be
/// the private key's.
struct Key(Zeroizing<[u8; KEY_LEN]>);

impl<'de> Deserialize<'de> for Key {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Digits;

        impl Visitor<'_> for Digits {
            type Value = Key;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a key as 64 hex digits")
            }

            fn visit_str<E: de::Error>(self, digits: &str) -> Result<Key, E> {
                let mut key = Zeroizing::new([0; KEY_LEN]);
                hex::decode_to_slice(digits, key.as_mut_slice())
                    .map_err(|_| E::custom("a key is not 64 hex digits"))?;
                Ok(Key(key))
            }
        }

        deserializer.deserialize_str(Digits)
    }
}

impl Credential {
    /// Reads a credential as `taipe-server admin identity issue` prints it.
    ///
    /// # Errors
    ///
    /// Returns [`CredentialError`] if the file cannot be read, or is not that
    /// JSON with each key as 64 hex digits.
    pub fn load(path: &Path) -> Result<Self, CredentialError> {
        let bytes = Zeroizing::new(fs::read(path).map_err(|source| CredentialError::Read {
            path: path.to_owned(),
            source,
        })?);
        let issued: Issued =
            serde_json::from_slice(&bytes).map_err(|source| CredentialError::Json {
                path: path.to_owned(),
                source,
            })?;
        Ok(Self {
            private_key: issued.private_key.0,
            server_key: *issued.server_key.0,
        })
    }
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
            assert!(matches!(load(&json), Err(CredentialError::Json { .. })));
        }
    }

    #[test]
    fn refuses_json_without_the_keys() {
        assert!(matches!(
            load(r#"{"server_key":"00"}"#),
            Err(CredentialError::Json { .. })
        ));
    }

    #[test]
    fn an_error_never_quotes_a_key() {
        let digits = "0a".repeat(31);
        for private_key in [
            format!("{digits}zz"),
            format!("{digits}\\u0030a"),
            "0a".repeat(33),
        ] {
            let json = format!(r#"{{"private_key":"{private_key}","server_key":7}}"#);
            let error = load(&json).err().unwrap().to_string();
            assert!(!error.contains(&digits[..16]), "{error}");
        }
    }
}
