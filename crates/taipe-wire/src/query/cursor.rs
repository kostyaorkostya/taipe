//! The query worker's seal of the cursors it hands out, as
//! `docs/spec/wire.md` "Cursors" lays them out.

use bytes::Bytes;
use chacha20poly1305::aead::AeadInOut;
use chacha20poly1305::{KeyInit, XChaCha20Poly1305};
use taipe_core::search::{Cursor, CursorAd, MAX_CURSOR, SealedCursor};
use zeroize::Zeroizing;

use super::Violation;
use super::convert::Wire;

/// The key the query worker seals cursors under, drawn at its start.
pub struct CursorKey(Zeroizing<[u8; Self::LEN]>);

impl CursorKey {
    pub const LEN: usize = 32;
    pub const NONCE_LEN: usize = 24;
    const TAG_LEN: usize = 16;
    /// Length of every cursor the key seals.
    pub const SEALED_LEN: usize = Self::NONCE_LEN + Cursor::PLAINTEXT_LEN + Self::TAG_LEN;

    #[must_use]
    pub fn new(key: Zeroizing<[u8; Self::LEN]>) -> Self {
        Self(key)
    }

    /// Seals `cursor` under `ad` with `nonce`, which must never seal another
    /// cursor under this key.
    #[must_use]
    #[allow(
        clippy::missing_panics_doc,
        reason = "a cursor is far below the cipher's message limit, and SEALED_LEN fits MAX_CURSOR"
    )]
    pub fn seal(
        &self,
        nonce: [u8; Self::NONCE_LEN],
        cursor: &Cursor,
        ad: &CursorAd,
    ) -> SealedCursor {
        let mut plaintext = cursor.encode();
        let tag = self
            .cipher()
            .encrypt_inout_detached(&nonce.into(), &ad.0, plaintext.as_mut_slice().into())
            .expect("a cursor is far below XChaCha20-Poly1305's message limit");
        let sealed = [&nonce[..], &plaintext, &tag].concat();
        SealedCursor::new(sealed.into()).expect("a sealed cursor fits its cap")
    }

    /// Returns the cursor in `sealed` if this key sealed it under `ad`.
    #[must_use]
    pub fn open(&self, sealed: &SealedCursor, ad: &CursorAd) -> Option<Cursor> {
        let bytes: &[u8; Self::SEALED_LEN] = sealed.as_bytes().try_into().ok()?;
        let tag_at = Self::SEALED_LEN - Self::TAG_LEN;
        let mut nonce = [0; Self::NONCE_LEN];
        nonce.copy_from_slice(&bytes[..Self::NONCE_LEN]);
        let mut plaintext = [0; Cursor::PLAINTEXT_LEN];
        plaintext.copy_from_slice(&bytes[Self::NONCE_LEN..tag_at]);
        let mut tag = [0; Self::TAG_LEN];
        tag.copy_from_slice(&bytes[tag_at..]);
        self.cipher()
            .decrypt_inout_detached(
                &nonce.into(),
                &ad.0,
                plaintext.as_mut_slice().into(),
                (&tag).into(),
            )
            .ok()?;
        Cursor::decode(&plaintext)
    }

    fn cipher(&self) -> XChaCha20Poly1305 {
        XChaCha20Poly1305::new((&*self.0).into())
    }
}

const _: () = assert!(CursorKey::SEALED_LEN <= MAX_CURSOR);

impl Wire for SealedCursor {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        self.into_bytes()
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        Self::new(bytes).ok_or(Violation::Cursor)
    }
}
