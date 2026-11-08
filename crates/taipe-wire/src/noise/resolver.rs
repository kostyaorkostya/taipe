use std::convert::Infallible;
use std::sync::{Arc, Mutex, PoisonError};

use curve25519_dalek::MontgomeryPoint;
use rand_core::{TryCryptoRng, TryRng};
use snow::Error;
use snow::params::{CipherChoice, DHChoice, HashChoice};
use snow::resolvers::{CryptoResolver, DefaultResolver};
use snow::types::{Cipher, Dh, Hash, Random};
use zeroize::Zeroize;

const KEY_LEN: usize = 32;

/// Where the ephemeral key of one handshake leaves its Elligator2
/// representative when snow generates it.
#[derive(Clone, Default)]
pub(crate) struct RepresentativeSlot(Arc<Mutex<Option<[u8; KEY_LEN]>>>);

impl RepresentativeSlot {
    /// Returns the representative of the last ephemeral key generated, if one
    /// was generated since the last call.
    pub(crate) fn take(&self) -> Option<[u8; KEY_LEN]> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }

    fn put(&self, representative: [u8; KEY_LEN]) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(representative);
    }
}

/// Resolves X25519 to keys whose generated public point has a representative,
/// and everything else as snow's default resolver does.
pub(crate) struct HiddenResolver {
    slot: RepresentativeSlot,
}

impl HiddenResolver {
    pub(crate) fn new(slot: RepresentativeSlot) -> Self {
        Self { slot }
    }
}

impl CryptoResolver for HiddenResolver {
    fn resolve_rng(&self) -> Option<Box<dyn Random>> {
        DefaultResolver.resolve_rng()
    }

    fn resolve_dh(&self, choice: &DHChoice) -> Option<Box<dyn Dh>> {
        match choice {
            DHChoice::Curve25519 => Some(Box::new(HiddenDh::new(self.slot.clone()))),
            DHChoice::Curve448 => None,
        }
    }

    fn resolve_hash(&self, choice: &HashChoice) -> Option<Box<dyn Hash>> {
        DefaultResolver.resolve_hash(choice)
    }

    fn resolve_cipher(&self, choice: &CipherChoice) -> Option<Box<dyn Cipher>> {
        DefaultResolver.resolve_cipher(choice)
    }
}

/// X25519 whose generated keys are torsion-dirty and have a representative,
/// which it leaves in its slot. A key that is set, such as a static one, is
/// plain X25519.
struct HiddenDh {
    privkey: [u8; KEY_LEN],
    pubkey: [u8; KEY_LEN],
    slot: RepresentativeSlot,
}

impl HiddenDh {
    fn new(slot: RepresentativeSlot) -> Self {
        Self {
            privkey: [0; KEY_LEN],
            pubkey: [0; KEY_LEN],
            slot,
        }
    }
}

impl Drop for HiddenDh {
    fn drop(&mut self) {
        self.privkey.zeroize();
    }
}

impl Dh for HiddenDh {
    fn name(&self) -> &'static str {
        "25519"
    }

    fn pub_len(&self) -> usize {
        KEY_LEN
    }

    fn priv_len(&self) -> usize {
        KEY_LEN
    }

    fn set(&mut self, privkey: &[u8]) {
        let len = privkey.len().min(KEY_LEN);
        self.privkey = [0; KEY_LEN];
        self.privkey[..len].copy_from_slice(&privkey[..len]);
        self.pubkey = MontgomeryPoint::mul_base_clamped(self.privkey).to_bytes();
    }

    fn generate(&mut self, rng: &mut dyn Random) -> Result<(), Error> {
        let mut rng = SnowRng { rng, failed: false };
        let key = elligator2::generate(&mut rng);
        if rng.failed {
            return Err(Error::Rng);
        }
        let key = key.ok_or(Error::Rng)?;
        self.privkey = *key.secret_bytes();
        self.pubkey = *key.point();
        self.slot.put(*key.representative());
        Ok(())
    }

    fn pubkey(&self) -> &[u8] {
        &self.pubkey
    }

    fn privkey(&self) -> &[u8] {
        &self.privkey
    }

    fn dh(&self, pubkey: &[u8], out: &mut [u8]) -> Result<(), Error> {
        let pubkey = pubkey
            .get(..KEY_LEN)
            .and_then(|key| <[u8; KEY_LEN]>::try_from(key).ok())
            .ok_or(Error::Dh)?;
        let shared = MontgomeryPoint(pubkey).mul_clamped(self.privkey).to_bytes();
        if shared == [0; KEY_LEN] {
            return Err(Error::Dh);
        }
        out.get_mut(..KEY_LEN)
            .ok_or(Error::Dh)?
            .copy_from_slice(&shared);
        Ok(())
    }
}

/// snow's random source as the infallible RNG `elligator2` takes. A failure
/// fills zeros and is recorded, for the caller to report once generating
/// returns.
struct SnowRng<'a> {
    rng: &'a mut dyn Random,
    failed: bool,
}

impl TryRng for SnowRng<'_> {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Infallible> {
        let mut bytes = [0; 4];
        self.try_fill_bytes(&mut bytes)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn try_next_u64(&mut self) -> Result<u64, Infallible> {
        let mut bytes = [0; 8];
        self.try_fill_bytes(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn try_fill_bytes(&mut self, dst: &mut [u8]) -> Result<(), Infallible> {
        if self.rng.try_fill_bytes(dst).is_err() {
            self.failed = true;
            dst.fill(0);
        }
        Ok(())
    }
}

impl TryCryptoRng for SnowRng<'_> {}
