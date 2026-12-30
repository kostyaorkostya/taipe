//! Memory-only Web UI credentials matching `taipe`'s credential format.

use std::fmt;

use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, Visitor};
use taipe_core::registry::PublicKey;
use taipe_wire::noise::KEY_LEN;
use zeroize::Zeroizing;

/// Errors returned when parsing a login form or credential JSON.
///
/// No variant ever embeds input text, so private key digits cannot leak into
/// UI messages or logs.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
pub enum CredentialError {
    #[error("enter a credential JSON or both server_key and private_key")]
    Empty,
    #[error("server_key is required")]
    MissingServerKey,
    #[error("private_key is required")]
    MissingPrivateKey,
    #[error("server_key must be 64 hex digits")]
    InvalidServerKey,
    #[error("private_key must be 64 hex digits")]
    InvalidPrivateKey,
    #[error("credential JSON must be an object with 64-hex-digit private_key and server_key")]
    InvalidJson,
    #[error("server_key field does not match server_key in credential JSON")]
    ServerKeyMismatch,
}

/// An identity's private key and the pinned server public key held only in
/// linear memory.
#[derive(Clone)]
pub struct WebCredential {
    private_key: Zeroizing<[u8; KEY_LEN]>,
    server_key: [u8; KEY_LEN],
}

impl PartialEq for WebCredential {
    fn eq(&self, other: &Self) -> bool {
        *self.private_key == *other.private_key && self.server_key == other.server_key
    }
}

impl Eq for WebCredential {}

impl fmt::Debug for WebCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebCredential")
            .field("server_key", &self.server_key_hex())
            .field("private_key", &"<redacted>")
            .finish()
    }
}

impl WebCredential {
    pub const KEY_HEX_LEN: usize = KEY_LEN * 2;

    pub fn new(private_key: Zeroizing<[u8; KEY_LEN]>, server_key: [u8; KEY_LEN]) -> Self {
        Self {
            private_key,
            server_key,
        }
    }

    /// Parses one-line JSON matching `taipe-server admin identity issue` and
    /// `taipe keygen`, ignoring extra metadata fields such as `identity`.
    pub fn parse_json(input: &str) -> Result<Self, CredentialError> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Err(CredentialError::Empty);
        }
        let mut deserializer = serde_json::Deserializer::from_str(trimmed);
        let parsed = IssuedJson::deserialize(&mut deserializer).map_err(|err| {
            let msg = err.to_string();
            if msg.starts_with(IssuedJson::TAG_INVALID_PRIVATE_KEY) {
                CredentialError::InvalidPrivateKey
            } else if msg.starts_with(IssuedJson::TAG_INVALID_SERVER_KEY) {
                CredentialError::InvalidServerKey
            } else if msg.starts_with(IssuedJson::TAG_MISSING_PRIVATE_KEY) {
                CredentialError::MissingPrivateKey
            } else if msg.starts_with(IssuedJson::TAG_MISSING_SERVER_KEY) {
                CredentialError::MissingServerKey
            } else {
                CredentialError::InvalidJson
            }
        })?;
        deserializer
            .end()
            .map_err(|_| CredentialError::InvalidJson)?;
        Ok(Self {
            private_key: parsed.private_key,
            server_key: *parsed.server_key,
        })
    }

    /// Parses separate `server_key` and `private_key` 64-hex-digit strings.
    pub fn parse_pair(server_key: &str, private_key: &str) -> Result<Self, CredentialError> {
        let server_key = server_key.trim();
        let private_key = private_key.trim();
        if server_key.is_empty() && private_key.is_empty() {
            return Err(CredentialError::Empty);
        }
        if server_key.is_empty() {
            return Err(CredentialError::MissingServerKey);
        }
        if private_key.is_empty() {
            return Err(CredentialError::MissingPrivateKey);
        }
        let server = Self::decode_key_hex(server_key, CredentialError::InvalidServerKey)?;
        let private = Self::decode_key_hex(private_key, CredentialError::InvalidPrivateKey)?;
        Ok(Self {
            private_key: private,
            server_key: *server,
        })
    }

    /// Parses the login form inputs: `secret_input` may hold either credential
    /// JSON or a 64-hex-digit `private_key` paired with `server_key_input`.
    pub fn parse_login(
        server_key_input: &str,
        secret_input: &str,
    ) -> Result<Self, CredentialError> {
        let server = server_key_input.trim();
        let secret = secret_input.trim();
        if server.is_empty() && secret.is_empty() {
            return Err(CredentialError::Empty);
        }
        if secret.starts_with('{') {
            let credential = Self::parse_json(secret)?;
            if !server.is_empty() {
                let explicit = Self::decode_key_hex(server, CredentialError::InvalidServerKey)?;
                if *explicit != credential.server_key {
                    return Err(CredentialError::ServerKeyMismatch);
                }
            }
            return Ok(credential);
        }
        Self::parse_pair(server, secret)
    }

    pub fn private_key(&self) -> &[u8; KEY_LEN] {
        &self.private_key
    }

    pub fn server_key(&self) -> &[u8; KEY_LEN] {
        &self.server_key
    }

    pub fn server_key_hex(&self) -> String {
        hex::encode(self.server_key)
    }

    pub fn public_key(&self) -> PublicKey {
        PublicKey::of(&self.private_key)
    }

    fn decode_key_hex(
        digits: &str,
        error: CredentialError,
    ) -> Result<Zeroizing<[u8; KEY_LEN]>, CredentialError> {
        if digits.len() != Self::KEY_HEX_LEN {
            return Err(error);
        }
        let mut key = Zeroizing::new([0u8; KEY_LEN]);
        hex::decode_to_slice(digits, key.as_mut_slice()).map_err(|_| error)?;
        Ok(key)
    }
}

struct IssuedJson {
    private_key: Zeroizing<[u8; KEY_LEN]>,
    server_key: Zeroizing<[u8; KEY_LEN]>,
}

impl IssuedJson {
    const TAG_INVALID_PRIVATE_KEY: &'static str = "taipe_invalid_private_key";
    const TAG_INVALID_SERVER_KEY: &'static str = "taipe_invalid_server_key";
    const TAG_MISSING_PRIVATE_KEY: &'static str = "taipe_missing_private_key";
    const TAG_MISSING_SERVER_KEY: &'static str = "taipe_missing_server_key";
}

struct KeySeed(&'static str);

impl<'de> DeserializeSeed<'de> for KeySeed {
    type Value = Zeroizing<[u8; KEY_LEN]>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        struct KeyVisitor(&'static str);

        impl Visitor<'_> for KeyVisitor {
            type Value = Zeroizing<[u8; KEY_LEN]>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.0)
            }

            fn visit_str<E: de::Error>(self, digits: &str) -> Result<Self::Value, E> {
                if digits.len() != WebCredential::KEY_HEX_LEN {
                    return Err(E::custom(self.0));
                }
                let mut key = Zeroizing::new([0u8; KEY_LEN]);
                hex::decode_to_slice(digits, key.as_mut_slice()).map_err(|_| E::custom(self.0))?;
                Ok(key)
            }
        }

        deserializer
            .deserialize_str(KeyVisitor(self.0))
            .map_err(|err| {
                if err.to_string().starts_with(self.0) {
                    err
                } else {
                    de::Error::custom(self.0)
                }
            })
    }
}

impl IssuedJson {
    fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IssuedVisitor;

        impl<'de> Visitor<'de> for IssuedVisitor {
            type Value = IssuedJson;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("credential object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut private_key = None;
                let mut server_key = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "private_key" => {
                            if private_key.is_some() {
                                return Err(de::Error::custom("duplicate private_key"));
                            }
                            private_key = Some(
                                map.next_value_seed(KeySeed(IssuedJson::TAG_INVALID_PRIVATE_KEY))?,
                            );
                        }
                        "server_key" => {
                            if server_key.is_some() {
                                return Err(de::Error::custom("duplicate server_key"));
                            }
                            server_key = Some(
                                map.next_value_seed(KeySeed(IssuedJson::TAG_INVALID_SERVER_KEY))?,
                            );
                        }
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                let server_key = server_key
                    .ok_or_else(|| de::Error::custom(IssuedJson::TAG_MISSING_SERVER_KEY))?;
                let private_key = private_key
                    .ok_or_else(|| de::Error::custom(IssuedJson::TAG_MISSING_PRIVATE_KEY))?;
                Ok(IssuedJson {
                    private_key,
                    server_key,
                })
            }
        }

        deserializer.deserialize_map(IssuedVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex_bytes(byte: u8) -> String {
        format!("{byte:02x}").repeat(KEY_LEN)
    }

    #[test]
    fn parses_issued_json_and_ignores_extra_fields() {
        let priv_hex = hex_bytes(0x0a);
        let srv_hex = "B0".repeat(KEY_LEN);
        let json = format!(
            r#"  {{"identity":{{"id":"00","name":"web"}},"private_key":"{priv_hex}","server_key":"{srv_hex}"}}  "#
        );
        let cred = WebCredential::parse_json(&json).unwrap();
        assert_eq!(*cred.private_key(), [0x0a; KEY_LEN]);
        assert_eq!(*cred.server_key(), [0xb0; KEY_LEN]);
        assert_eq!(cred.server_key_hex(), "b0".repeat(KEY_LEN));
        assert_eq!(cred.public_key(), PublicKey::of(&[0x0a; KEY_LEN]));
    }

    #[test]
    fn parses_separate_pair_and_login_modes() {
        let priv_hex = hex_bytes(0x11);
        let srv_hex = hex_bytes(0x22);

        let pair = WebCredential::parse_login(&format!(" {srv_hex}\n"), &format!("\t{priv_hex} "))
            .unwrap();
        assert_eq!(*pair.private_key(), [0x11; KEY_LEN]);
        assert_eq!(*pair.server_key(), [0x22; KEY_LEN]);

        let json = format!(r#"{{"private_key":"{priv_hex}","server_key":"{srv_hex}"}}"#);
        let from_json = WebCredential::parse_login("", &json).unwrap();
        assert_eq!(from_json, pair);

        let matching_both = WebCredential::parse_login(&srv_hex.to_uppercase(), &json).unwrap();
        assert_eq!(matching_both, pair);

        let mismatched = WebCredential::parse_login(&hex_bytes(0x33), &json).unwrap_err();
        assert_eq!(mismatched, CredentialError::ServerKeyMismatch);
    }

    #[test]
    fn rejects_missing_duplicate_trailing_and_malformed_inputs() {
        let good = hex_bytes(0xaa);
        assert_eq!(
            WebCredential::parse_login("", ""),
            Err(CredentialError::Empty)
        );
        assert_eq!(
            WebCredential::parse_login("   ", "  "),
            Err(CredentialError::Empty)
        );
        assert_eq!(
            WebCredential::parse_json("   "),
            Err(CredentialError::Empty)
        );
        assert_eq!(
            WebCredential::parse_login("", &good),
            Err(CredentialError::MissingServerKey)
        );
        assert_eq!(
            WebCredential::parse_login(&good, ""),
            Err(CredentialError::MissingPrivateKey)
        );
        assert_eq!(
            WebCredential::parse_pair("abcd", &good),
            Err(CredentialError::InvalidServerKey)
        );
        assert_eq!(
            WebCredential::parse_pair(&good, "abcd"),
            Err(CredentialError::InvalidPrivateKey)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(r#"{{"private_key":"{good}"}}"#)),
            Err(CredentialError::MissingServerKey)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(r#"{{"server_key":"{good}"}}"#)),
            Err(CredentialError::MissingPrivateKey)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(
                r#"{{"private_key":"{good}","private_key":"{good}","server_key":"{good}"}}"#
            )),
            Err(CredentialError::InvalidJson)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(
                r#"{{"private_key":"{good}","server_key":"{good}"}} trailing"#
            )),
            Err(CredentialError::InvalidJson)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(
                r#"{{"private_key":"{good}","server_key":"{good}","server_key":"{good}"}}"#
            )),
            Err(CredentialError::InvalidJson)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(r#"{{"private_key":"bad","server_key":"{good}"}}"#)),
            Err(CredentialError::InvalidPrivateKey)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(r#"{{"private_key":"{good}","server_key":"bad"}}"#)),
            Err(CredentialError::InvalidServerKey)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(r#"{{"private_key":7,"server_key":"{good}"}}"#)),
            Err(CredentialError::InvalidPrivateKey)
        );
        assert_eq!(
            WebCredential::parse_json(&format!(r#"{{"private_key":"{good}","server_key":7}}"#)),
            Err(CredentialError::InvalidServerKey)
        );
        let valid_json = format!(r#"{{"private_key":"{good}","server_key":"{good}"}}"#);
        assert_eq!(
            WebCredential::parse_login("not-hex", &valid_json),
            Err(CredentialError::InvalidServerKey)
        );
        assert_eq!(
            WebCredential::parse_json("[]"),
            Err(CredentialError::InvalidJson)
        );
    }

    #[test]
    fn errors_and_debug_never_leak_private_key_digits() {
        let secret_fragment = "c0ffee1234567890";
        let secret_short = format!("{secret_fragment}deadbeef");
        let secret_bad_hex = format!("{secret_fragment}{}", "ab".repeat(23)) + "zz";
        let secret_long = format!("{secret_fragment}{}", "ab".repeat(25));
        let good_srv = hex_bytes(0x55);

        let inputs = [
            WebCredential::parse_pair(&good_srv, &secret_short).unwrap_err(),
            WebCredential::parse_pair(&good_srv, &secret_bad_hex).unwrap_err(),
            WebCredential::parse_pair(&good_srv, &secret_long).unwrap_err(),
            WebCredential::parse_json(&format!(
                r#"{{"private_key":"{secret_bad_hex}","server_key":"{good_srv}"}}"#
            ))
            .unwrap_err(),
            WebCredential::parse_json(&format!(
                r#"{{"private_key":"{secret_short}","server_key":7}}"#
            ))
            .unwrap_err(),
            WebCredential::parse_json(&format!(
                r#"{{"private_key":1234567890,"server_key":"{good_srv}"}}"#
            ))
            .unwrap_err(),
            WebCredential::parse_json(&format!(r#"{{"private_key":"{secret_short}"#)).unwrap_err(),
            WebCredential::parse_login(&secret_bad_hex, &secret_short).unwrap_err(),
        ];

        for err in inputs {
            let display = err.to_string();
            let debug = format!("{err:?}");
            assert!(
                !display.contains(secret_fragment),
                "display leaked: {display}"
            );
            assert!(!debug.contains(secret_fragment), "debug leaked: {debug}");
            assert!(!display.contains("deadbeef"), "display leaked: {display}");
            assert!(!display.contains("1234567890"), "display leaked: {display}");
        }

        let cred =
            WebCredential::parse_pair(&good_srv, &format!("{secret_fragment}{}", "ab".repeat(24)))
                .unwrap();
        let debug = format!("{cred:?}");
        assert!(
            !debug.contains(secret_fragment),
            "Debug leaked key: {debug}"
        );
        assert!(debug.contains("<redacted>"), "{debug}");
        assert!(debug.contains(&good_srv), "{debug}");
    }
}
