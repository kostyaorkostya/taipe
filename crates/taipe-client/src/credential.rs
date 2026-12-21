use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde::de::{self, Deserializer, MapAccess, Visitor};
use taipe_core::registry::PublicKey;
use taipe_wire::noise::KEY_LEN;
use taipe_wire::{Random, RandomError};
use zeroize::Zeroizing;

/// An identity's private key and the server's public key, which the client
/// pins.
#[derive(Clone)]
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

/// A credential as a configuration holds it inline.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Inline {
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
    /// Makes a credential pinning `server_key`, its private key drawn from
    /// `random`.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] if `random` cannot draw.
    pub fn generate(server_key: [u8; KEY_LEN], random: &dyn Random) -> Result<Self, RandomError> {
        let mut private_key = Zeroizing::new([0; KEY_LEN]);
        random.fill(private_key.as_mut_slice())?;
        Ok(Self {
            private_key,
            server_key,
        })
    }

    /// Returns the public key of the credential's private key, the key
    /// `taipe-server admin identity grant --key` takes.
    #[must_use]
    pub fn public_key(&self) -> PublicKey {
        PublicKey::of(&self.private_key)
    }

    /// Returns the credential as JSON on one line, with the keys of what
    /// `taipe-server admin identity issue` prints that [`Self::load`] reads.
    /// The JSON is written once in place, so that wiping it wipes every copy
    /// of the private key's digits.
    #[must_use]
    pub fn to_json(&self) -> Zeroizing<Vec<u8>> {
        const PRIVATE: &[u8] = br#"{"private_key":""#;
        const SERVER: &[u8] = br#"","server_key":""#;
        const END: &[u8] = b"\"}\n";
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut json = Zeroizing::new(Vec::with_capacity(
            PRIVATE.len() + SERVER.len() + END.len() + 4 * KEY_LEN,
        ));
        let hex = |json: &mut Vec<u8>, key: &[u8; KEY_LEN]| {
            for byte in key {
                json.push(DIGITS[usize::from(byte >> 4)]);
                json.push(DIGITS[usize::from(byte & 0xf)]);
            }
        };
        json.extend_from_slice(PRIVATE);
        hex(&mut json, &self.private_key);
        json.extend_from_slice(SERVER);
        hex(&mut json, &self.server_key);
        json.extend_from_slice(END);
        json
    }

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

/// A configuration's `credential`: the name of a credential file, or a
/// table holding the credential's `private_key` and `server_key` as the file
/// does.
pub enum CredentialSetting {
    File(PathBuf),
    Inline(Credential),
}

impl CredentialSetting {
    /// Returns the credential, reading a file named by a relative path from
    /// `directory`.
    ///
    /// # Errors
    ///
    /// Returns [`CredentialError`] if the file cannot be read or holds no
    /// credential.
    pub fn load(&self, directory: &Path) -> Result<Credential, CredentialError> {
        match self {
            Self::File(path) => Credential::load(&directory.join(path)),
            Self::Inline(credential) => Ok(credential.clone()),
        }
    }
}

impl fmt::Debug for CredentialSetting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Inline(_) => f.write_str("Inline"),
        }
    }
}

impl<'de> Deserialize<'de> for CredentialSetting {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Setting;

        impl<'de> Visitor<'de> for Setting {
            type Value = CredentialSetting;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a credential file, or a table of private_key and server_key")
            }

            fn visit_str<E: de::Error>(self, path: &str) -> Result<CredentialSetting, E> {
                Ok(CredentialSetting::File(path.into()))
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<CredentialSetting, M::Error> {
                let inline = Inline::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(CredentialSetting::Inline(Credential {
                    private_key: inline.private_key.0,
                    server_key: *inline.server_key.0,
                }))
            }
        }

        deserializer.deserialize_any(Setting)
    }
}

/// A configuration's TOML refused, said with the line and column it points
/// at but without quoting the configuration, which may hold a credential.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct TomlError(String);

impl TomlError {
    /// Returns `error`, refusing the configuration `text`, said with the
    /// line and column toml gives it and without the copy of `text` it
    /// holds.
    #[must_use]
    pub fn new(mut error: toml::de::Error, text: &str) -> Self {
        error.set_input(None);
        let said = error.to_string();
        let said = said.trim_end();
        Self(match error.span() {
            Some(span) => {
                let bytes = text.as_bytes();
                let start = span.start.min(bytes.len());
                let line_start = bytes[..start]
                    .iter()
                    .rposition(|byte| *byte == b'\n')
                    .map_or(0, |newline| newline + 1);
                let line = text[..line_start].matches('\n').count() + 1;
                let column = text
                    .get(line_start..start)
                    .map_or(start - line_start, |before| before.chars().count())
                    + 1;
                format!("at line {line}, column {column}: {said}")
            }
            None => said.to_owned(),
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

    /// Fills every draw with `self.0`.
    struct Fixed(u8);

    impl Random for Fixed {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
            bytes.fill(self.0);
            Ok(())
        }
    }

    struct Failing;

    impl Random for Failing {
        fn fill(&self, _: &mut [u8]) -> Result<(), RandomError> {
            Err(RandomError("no entropy".to_owned()))
        }
    }

    #[test]
    fn a_generated_credential_draws_its_private_key_and_pins_the_server_key_given() {
        let credential = Credential::generate([0xb0; 32], &Fixed(0x0a)).unwrap();
        assert_eq!(*credential.private_key, [0x0a; 32]);
        assert_eq!(credential.server_key, [0xb0; 32]);
        assert_eq!(credential.public_key(), PublicKey::of(&[0x0a; 32]));
        let refused = Credential::generate([0xb0; 32], &Failing).err().unwrap();
        assert_eq!(refused.to_string(), "cannot draw random bytes: no entropy");
    }

    #[test]
    fn a_credential_as_json_is_one_line_that_reads_back() {
        let credential = Credential::generate([0xb0; 32], &Fixed(0x0a)).unwrap();
        let json = credential.to_json();
        assert_eq!(
            String::from_utf8(json.to_vec()).unwrap(),
            format!(
                "{{\"private_key\":\"{}\",\"server_key\":\"{}\"}}\n",
                "0a".repeat(32),
                "b0".repeat(32)
            )
        );
        let read = load(std::str::from_utf8(&json).unwrap()).unwrap();
        assert_eq!(*read.private_key, [0x0a; 32]);
        assert_eq!(read.server_key, [0xb0; 32]);
    }

    #[derive(Deserialize, Debug)]
    struct Configured {
        credential: CredentialSetting,
    }

    fn setting(toml: &str) -> Result<CredentialSetting, toml::de::Error> {
        toml::from_str::<Configured>(toml).map(|configured| configured.credential)
    }

    #[test]
    fn a_setting_is_a_file_or_the_credential_inline_and_both_load_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let json = format!(
            r#"{{"private_key":"{}","server_key":"{}"}}"#,
            "0a".repeat(32),
            "b0".repeat(32)
        );
        std::fs::write(dir.path().join("c.json"), json).unwrap();
        let file = setting("credential = \"c.json\"\n").unwrap();
        assert_eq!(format!("{file:?}"), "File(\"c.json\")");
        let absolute = setting(&format!(
            "credential = \"{}\"\n",
            dir.path().join("c.json").display()
        ))
        .unwrap();
        let inline = setting(&format!(
            "[credential]\nprivate_key = \"{}\"\nserver_key = \"{}\"\n",
            "0a".repeat(32),
            "b0".repeat(32)
        ))
        .unwrap();
        assert_eq!(format!("{inline:?}"), "Inline");
        for loaded in [
            file.load(dir.path()).unwrap(),
            absolute.load(Path::new("/nowhere")).unwrap(),
            inline.load(Path::new("/nowhere")).unwrap(),
        ] {
            assert_eq!(*loaded.private_key, [0x0a; 32]);
            assert_eq!(loaded.server_key, [0xb0; 32]);
        }
        assert!(matches!(
            file.load(Path::new("/nowhere")),
            Err(CredentialError::Read { .. })
        ));
    }

    #[test]
    fn a_setting_naming_a_file_and_holding_the_credential_is_refused() {
        let both = format!(
            "credential = \"c.json\"\n[credential]\nprivate_key = \"{}\"\nserver_key = \"{}\"\n",
            "0a".repeat(32),
            "b0".repeat(32)
        );
        let error = setting(&both).unwrap_err();
        assert_eq!(error.message(), "duplicate key");
    }

    #[test]
    fn an_inline_credential_is_refused_unless_it_holds_both_keys_alone() {
        let key = "0a".repeat(32);
        for (toml, says) in [
            (
                format!("credential = {{ private_key = \"{key}\" }}\n"),
                "missing field `server_key`",
            ),
            (
                format!(
                    "credential = {{ private_key = \"{key}\", server_key = \"{key}\", x = 1 }}\n"
                ),
                "unknown field `x`",
            ),
            (
                format!("credential = {{ private_key = \"{key}zz\", server_key = \"{key}\" }}\n"),
                "a key is not 64 hex digits",
            ),
            (
                "credential = 7\n".to_owned(),
                "expected a credential file, or a table of private_key and server_key",
            ),
        ] {
            let error = setting(&toml).unwrap_err();
            assert!(error.message().contains(says), "{error}");
        }
    }

    #[test]
    fn a_refusal_says_where_toml_does_without_quoting_the_configuration() {
        let key = "0a".repeat(32);
        for text in [
            "x = 1\ncredential = \"c.json\"\ny = [1,\n".to_owned(),
            format!("x = 1\n[credential]\nprivate_key = \"{key}\"\nserver_key = 5\n"),
            format!("credential = {{ \"é\" = 1, private_key = \"{key}\" }}\n"),
        ] {
            let error = setting(&text).unwrap_err();
            let quoted = error.to_string();
            let place = quoted
                .lines()
                .next()
                .and_then(|line| line.strip_prefix("TOML parse error "))
                .unwrap();
            let said = TomlError::new(error.clone(), &text).to_string();
            assert!(
                said.starts_with(&format!("{place}: {}", error.message())),
                "{said} / {quoted}"
            );
            assert!(!said.contains(&key[..16]), "{said}");
        }
    }

    #[test]
    fn a_refusal_without_a_place_says_only_what_is_wrong() {
        let error = <toml::de::Error as de::Error>::custom("no place");
        assert_eq!(TomlError::new(error, "x = 1\n").to_string(), "no place");
    }
}
