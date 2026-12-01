use chacha20poly1305::aead::AeadInOut;
use chacha20poly1305::{ChaCha20Poly1305, KeyInit};
use zeroize::Zeroizing;

use super::TAG_LEN;
use super::transport::TransportError;

/// One direction's Noise cipher state (Noise §5.1) with ChaCha20-Poly1305:
/// a key and the nonce of the next message, with empty associated data.
pub(super) struct CipherState {
    /// Boxed, so that moving the state copies no key byte.
    key: Box<Zeroizing<[u8; Self::KEY_LEN]>>,
    n: u64,
}

impl CipherState {
    pub(super) const KEY_LEN: usize = 32;
    const NONCE_LEN: usize = 12;
    /// The nonce Noise reserves for rekeying (§4.2, §5.1): no message is
    /// sealed or opened under it.
    const MAX_NONCE: u64 = u64::MAX;

    pub(super) fn new(key: &[u8; Self::KEY_LEN]) -> Self {
        let mut boxed = Box::new(Zeroizing::new([0; Self::KEY_LEN]));
        boxed.copy_from_slice(key);
        Self { key: boxed, n: 0 }
    }

    /// Encrypts `plaintext` in place and returns its tag.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::NonceExhausted`] once every nonce is used.
    pub(super) fn seal(&mut self, plaintext: &mut [u8]) -> Result<[u8; TAG_LEN], TransportError> {
        self.unexhausted()?;
        let tag = self
            .cipher()
            .encrypt_inout_detached(&Self::nonce(self.n).into(), &[], plaintext.into())
            .expect("a frame is far below ChaCha20-Poly1305's message limit");
        self.n += 1;
        Ok(tag.into())
    }

    /// Decrypts `ciphertext` in place if `tag` authenticates it; otherwise
    /// leaves it and the nonce as they were.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::Decrypt`] if `tag` does not authenticate
    /// `ciphertext`, or [`TransportError::NonceExhausted`] once every nonce
    /// is used.
    pub(super) fn open(
        &mut self,
        ciphertext: &mut [u8],
        tag: &[u8; TAG_LEN],
    ) -> Result<(), TransportError> {
        self.unexhausted()?;
        self.cipher()
            .decrypt_inout_detached(
                &Self::nonce(self.n).into(),
                &[],
                ciphertext.into(),
                tag.into(),
            )
            .map_err(|_| TransportError::Decrypt)?;
        self.n += 1;
        Ok(())
    }

    /// Rekeys as Noise §4.2 REKEY does, leaving the nonce as it is.
    pub(super) fn rekey(&mut self) {
        let cipher = self.cipher();
        **self.key = [0; Self::KEY_LEN];
        cipher
            .encrypt_inout_detached(
                &Self::nonce(Self::MAX_NONCE).into(),
                &[],
                self.key.as_mut_slice().into(),
            )
            .expect("32 bytes are below ChaCha20-Poly1305's message limit");
    }

    fn unexhausted(&self) -> Result<(), TransportError> {
        if self.n == Self::MAX_NONCE {
            Err(TransportError::NonceExhausted)
        } else {
            Ok(())
        }
    }

    fn cipher(&self) -> ChaCha20Poly1305 {
        ChaCha20Poly1305::new((&**self.key).into())
    }

    /// Encodes `n` as Noise does for ChaCha20-Poly1305 (§12.3): four zero
    /// bytes, then `n` little-endian.
    fn nonce(n: u64) -> [u8; Self::NONCE_LEN] {
        let mut nonce = [0; Self::NONCE_LEN];
        nonce[4..].copy_from_slice(&n.to_le_bytes());
        nonce
    }

    #[cfg(test)]
    pub(super) fn at(key: &[u8; Self::KEY_LEN], n: u64) -> Self {
        Self {
            n,
            ..Self::new(key)
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use snow::{Builder, StatelessTransportState};

    use super::*;

    const PARAMS: &str = "Noise_NN_25519_ChaChaPoly_BLAKE2s";

    /// Returns the initiator's end of a finished handshake as snow's
    /// stateless transport, with the key it seals with.
    fn snow_initiator() -> (
        StatelessTransportState,
        Zeroizing<[u8; CipherState::KEY_LEN]>,
    ) {
        let mut initiator = Builder::new(PARAMS.parse().unwrap())
            .build_initiator()
            .unwrap();
        let mut responder = Builder::new(PARAMS.parse().unwrap())
            .build_responder()
            .unwrap();
        let mut message = [0; 64];
        let len = initiator.write_message(&[], &mut message).unwrap();
        responder.read_message(&message[..len], &mut []).unwrap();
        let len = responder.write_message(&[], &mut message).unwrap();
        initiator.read_message(&message[..len], &mut []).unwrap();
        let key = Zeroizing::new(initiator.dangerously_get_raw_split().0);
        (initiator.into_stateless_transport_mode().unwrap(), key)
    }

    proptest! {
        #[test]
        fn a_sealed_message_is_what_snow_seals_under_the_same_nonce(
            n in 0..CipherState::MAX_NONCE,
            plaintext in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            let (initiator, key) = snow_initiator();
            let mut expected = vec![0; plaintext.len() + TAG_LEN];
            initiator.write_message(n, &plaintext, &mut expected).unwrap();
            let mut sealed = plaintext.clone();
            let tag = CipherState::at(&key, n).seal(&mut sealed).unwrap();
            sealed.extend_from_slice(&tag);
            prop_assert_eq!(sealed, expected);
        }
    }

    #[test]
    fn a_cipher_state_seals_under_its_last_nonce_then_refuses() {
        let mut cipher = CipherState::at(&[7; CipherState::KEY_LEN], CipherState::MAX_NONCE - 1);
        cipher.seal(&mut [1, 2, 3]).unwrap();
        let mut plaintext = [1, 2, 3];
        assert!(matches!(
            cipher.seal(&mut plaintext),
            Err(TransportError::NonceExhausted)
        ));
        assert_eq!(plaintext, [1, 2, 3]);
    }

    #[test]
    fn a_cipher_state_refuses_to_open_under_the_reserved_nonce() {
        let key = Zeroizing::new([7; CipherState::KEY_LEN]);
        let mut sealed = [1, 2, 3];
        let tag = CipherState::at(&key, CipherState::MAX_NONCE - 1)
            .seal(&mut sealed)
            .unwrap();
        let mut opening = CipherState::at(&key, CipherState::MAX_NONCE - 1);
        opening.open(&mut sealed, &tag).unwrap();
        assert!(matches!(
            opening.open(&mut sealed, &tag),
            Err(TransportError::NonceExhausted)
        ));
    }

    #[test]
    fn a_failed_open_leaves_the_nonce_and_the_ciphertext_as_they_were() {
        let key = Zeroizing::new([7; CipherState::KEY_LEN]);
        let mut sealing = CipherState::new(&key);
        let mut opening = CipherState::new(&key);
        let mut sealed = *b"data";
        let tag = sealing.seal(&mut sealed).unwrap();
        let mut forged = tag;
        forged[0] ^= 1;
        let mut ciphertext = sealed;
        assert!(matches!(
            opening.open(&mut ciphertext, &forged),
            Err(TransportError::Decrypt)
        ));
        assert_eq!(ciphertext, sealed);
        assert_eq!(opening.n, 0);
        opening.open(&mut ciphertext, &tag).unwrap();
        assert_eq!(&ciphertext, b"data");
        assert_eq!(opening.n, 1);
    }

    #[test]
    fn a_rekey_keeps_the_nonce() {
        let mut cipher = CipherState::at(&[7; CipherState::KEY_LEN], 5);
        let key = **cipher.key;
        cipher.rekey();
        assert_ne!(**cipher.key, key);
        assert_eq!(cipher.n, 5);
    }

    #[test]
    fn a_cipher_state_holds_its_key_behind_a_pointer() {
        assert_eq!(
            size_of::<CipherState>(),
            size_of::<Box<Zeroizing<[u8; CipherState::KEY_LEN]>>>() + size_of::<u64>()
        );
        let key: Box<Zeroizing<[u8; CipherState::KEY_LEN]>> =
            CipherState::new(&[7; CipherState::KEY_LEN]).key;
        assert_eq!(**key, [7; CipherState::KEY_LEN]);
    }
}
