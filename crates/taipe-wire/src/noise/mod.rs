//! Noise: the handshake and transport under the message layer, with
//! ephemeral keys sent as Elligator2 representatives.

mod cipher;
mod handshake;
mod resolver;
mod transport;

pub use handshake::{
    Answer, Answered, ClientHandshake, Established, HandshakeError, Hello, HelloReader, Lifetime,
    Limits, Reached, ServerKey, ServerKeys, StartNonce,
};
pub use transport::{Transport, TransportError};

use crate::{Random, RandomError};

/// Length of an X25519 key.
pub const KEY_LEN: usize = 32;
/// Length of a handshake hash, BLAKE2s's output.
pub const HASH_LEN: usize = 32;
const TAG_LEN: usize = 16;
/// Longest Noise message (Noise §3).
const MAX_NOISE_MESSAGE: usize = 65535;

/// How many bytes of padding a message carries: uniformly random below the
/// number of choices, a power of two, so that drawing it has no bias.
struct Padding(u32);

impl Padding {
    const HELLO: Self = Self::new(1024);
    const FRAME: Self = Self::new(64);

    const fn new(choices: u32) -> Self {
        assert!(choices.is_power_of_two());
        Self(choices)
    }

    /// Returns the most padding a message carries.
    const fn max(&self) -> usize {
        self.0 as usize - 1
    }

    fn draw(&self, random: &dyn Random) -> Result<usize, RandomError> {
        let mut bytes = [0; 4];
        random.fill(&mut bytes)?;
        Ok(usize::try_from(u32::from_le_bytes(bytes) % self.0).expect("a u32 fits usize"))
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::sync::Arc;

    use blake3::{Hasher, OutputReader};
    use curve25519_dalek::MontgomeryPoint;
    use snow::resolvers::CryptoResolver;
    use snow::types::Random;
    use snow::{Builder, HandshakeState};

    use super::handshake::split;
    use super::resolver::HiddenResolver;
    use super::{ServerKeys, TAG_LEN, Transport};
    use crate::OsRandom;

    const PARAMS: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";
    const PROLOGUE: &[u8] = b"taipe/test/1";

    fn hidden() -> HiddenResolver {
        HiddenResolver {
            random: Arc::new(OsRandom),
        }
    }

    fn builder(hidden: bool) -> Builder<'static> {
        let params = PARAMS.parse().unwrap();
        if hidden {
            Builder::with_resolver(params, Box::new(self::hidden()))
        } else {
            Builder::new(params)
        }
    }

    /// Returns an initiator and a responder, each hidden or stock.
    fn peers(hide_initiator: bool, hide_responder: bool) -> (HandshakeState, HandshakeState) {
        let server = Builder::new(PARAMS.parse().unwrap())
            .generate_keypair()
            .unwrap();
        let client = Builder::new(PARAMS.parse().unwrap())
            .generate_keypair()
            .unwrap();
        let initiator = builder(hide_initiator)
            .prologue(PROLOGUE)
            .unwrap()
            .local_private_key(&client.private)
            .unwrap()
            .remote_public_key(&server.public)
            .unwrap()
            .build_initiator()
            .unwrap();
        let responder = builder(hide_responder)
            .prologue(PROLOGUE)
            .unwrap()
            .local_private_key(&server.private)
            .unwrap()
            .build_responder()
            .unwrap();
        (initiator, responder)
    }

    /// Sends one handshake message from `from` to `to`. Its point is sent as
    /// the wire sends a hidden sender's: encoded to a representative, decoded
    /// back to the point.
    fn send(from: &mut HandshakeState, to: &mut HandshakeState, hidden: bool) {
        let mut message = vec![0; 1024];
        let len = from.write_message(b"payload", &mut message).unwrap();
        message.truncate(len);
        if hidden {
            let point = <[u8; 32]>::try_from(&message[..32]).unwrap();
            let representative = elligator2::to_representative(&point, 0x81)
                .expect("a generated point has a representative");
            assert_eq!(elligator2::from_representative(&representative), point);
        }
        let mut payload = vec![0; 1024];
        let len = to.read_message(&message, &mut payload).unwrap();
        assert_eq!(&payload[..len], b"payload");
    }

    fn complete(hide_initiator: bool, hide_responder: bool) {
        let (mut initiator, mut responder) = peers(hide_initiator, hide_responder);
        send(&mut initiator, &mut responder, hide_initiator);
        send(&mut responder, &mut initiator, hide_responder);
        assert_eq!(
            initiator.get_handshake_hash(),
            responder.get_handshake_hash()
        );
        let mut initiator = initiator.into_transport_mode().unwrap();
        let mut responder = responder.into_transport_mode().unwrap();
        let mut sealed = vec![0; 64];
        let len = initiator.write_message(b"data", &mut sealed).unwrap();
        let mut opened = vec![0; 64];
        let len = responder.read_message(&sealed[..len], &mut opened).unwrap();
        assert_eq!(&opened[..len], b"data");
    }

    /// Returns the masks over the lengths of the frames `end` sends, derived
    /// as the wire spec says.
    fn masks(end: &str, seed: &[u8; Transport::MASK_SEED_LEN], hash: &[u8]) -> OutputReader {
        Hasher::new_derive_key(&format!("taipe frame length v1 {end}"))
            .update(seed)
            .update(hash)
            .finalize_xof()
    }

    fn mask(masks: &mut OutputReader, len: [u8; 2]) -> [u8; 2] {
        let mut mask = [0; 2];
        masks.fill(&mut mask);
        [len[0] ^ mask[0], len[1] ^ mask[1]]
    }

    /// Exchanges frames in uneven bursts between a [`Transport`] at one end
    /// of a stock handshake and snow's own transport at the other, which
    /// rekeys after every frame as the wire does, and checks each arrives
    /// whole.
    fn interoperate(transport_initiates: bool) {
        let (mut initiator, mut responder) = peers(false, false);
        send(&mut initiator, &mut responder, false);
        send(&mut responder, &mut initiator, false);
        let (mut ours, theirs) = if transport_initiates {
            (initiator, responder)
        } else {
            (responder, initiator)
        };
        let seed = [7; Transport::MASK_SEED_LEN];
        let (keys, hash) = split(&mut ours);
        let mut transport =
            Transport::new(&keys, &hash, &seed, transport_initiates, Rc::new(OsRandom));
        let their_hash = theirs.get_handshake_hash().to_vec();
        assert_eq!(hash[..], their_hash[..]);
        let mut snow = theirs.into_transport_mode().unwrap();
        let (our_end, their_end) = if transport_initiates {
            ("client", "server")
        } else {
            ("server", "client")
        };
        let mut sent = masks(our_end, &seed, &their_hash);
        let mut received = masks(their_end, &seed, &their_hash);
        let (mut sealed_frames, mut opened_frames) = (0, 0);
        for round in 0..600_usize {
            for burst in 0..=round % 3 {
                let data = Vec::from_fn(round * 37 % 1500 + burst + 1, |at| {
                    (at ^ round).to_le_bytes()[0]
                });
                let mut wire = Vec::new();
                transport.seal(&data, &mut wire).unwrap();
                let (len, message) = wire.split_first_chunk::<2>().unwrap();
                assert_eq!(
                    usize::from(u16::from_be_bytes(mask(&mut sent, *len))),
                    message.len()
                );
                let mut plaintext = vec![0; message.len()];
                let plaintext_len = snow.read_message(message, &mut plaintext).unwrap();
                snow.rekey_incoming();
                let (rest, data_len) = plaintext[..plaintext_len].split_last_chunk::<2>().unwrap();
                assert_eq!(&rest[..usize::from(u16::from_be_bytes(*data_len))], data);
                sealed_frames += 1;
            }
            for burst in 0..=round % 4 {
                let data = Vec::from_fn(round * 53 % 1500 + burst, |at| (at * 7).to_le_bytes()[0]);
                let mut plaintext = data.clone();
                plaintext.resize(data.len() + burst * 9, 0);
                plaintext.extend_from_slice(&u16::try_from(data.len()).unwrap().to_be_bytes());
                let mut message = vec![0; plaintext.len() + TAG_LEN];
                let message_len = snow.write_message(&plaintext, &mut message).unwrap();
                snow.rekey_outgoing();
                let len = u16::try_from(message_len).unwrap().to_be_bytes();
                transport.push(&mask(&mut received, len));
                transport.push(&message[..message_len]);
                let mut opened = Vec::new();
                transport.open(&mut opened).unwrap();
                assert_eq!(opened, data);
                opened_frames += 1;
            }
        }
        assert!(sealed_frames >= 1000 && opened_frames >= 1000);
    }

    #[test]
    fn a_transport_that_initiates_interoperates_with_snow_over_rekeyed_frames() {
        interoperate(true);
    }

    #[test]
    fn a_transport_that_responds_interoperates_with_snow_over_rekeyed_frames() {
        interoperate(false);
    }

    #[test]
    #[should_panic(expected = "a handshake is split only once finished")]
    fn splitting_an_unfinished_handshake_panics() {
        let (mut initiator, mut responder) = peers(false, false);
        send(&mut initiator, &mut responder, false);
        split(&mut responder);
    }

    #[test]
    #[should_panic(expected = "a server has a primary key")]
    fn server_keys_without_a_primary_key_panic() {
        let _ = ServerKeys::new(Vec::new());
    }

    #[test]
    fn a_hidden_initiator_completes_a_handshake_with_a_stock_responder() {
        complete(true, false);
    }

    #[test]
    fn a_hidden_responder_completes_a_handshake_with_a_stock_initiator() {
        complete(false, true);
    }

    #[test]
    fn hidden_peers_complete_a_handshake() {
        complete(true, true);
    }

    /// Returns the public points of `count` keys the hidden resolver
    /// generates.
    fn generated(count: usize) -> Vec<[u8; 32]> {
        let mut rng = hidden().resolve_rng().unwrap();
        Vec::from_fn(count, |_| {
            let mut dh = hidden()
                .resolve_dh(&snow::params::DHChoice::Curve25519)
                .unwrap();
            dh.generate(&mut *rng).unwrap();
            <[u8; 32]>::try_from(dh.pubkey()).unwrap()
        })
    }

    #[test]
    fn every_generated_point_has_a_representative_for_every_tweak() {
        for point in generated(64) {
            for tweak in [0, 1, 0x40, 0x81, 0xc0, 0xff] {
                let representative = elligator2::to_representative(&point, tweak)
                    .expect("a generated point has a representative");
                assert_eq!(elligator2::from_representative(&representative), point);
                assert_eq!(representative[31] & 0xc0, tweak & 0xc0);
            }
        }
    }

    #[test]
    fn generated_points_are_not_all_of_prime_order() {
        let dirty = generated(64)
            .iter()
            .filter(|point| {
                !MontgomeryPoint(**point)
                    .to_edwards(0)
                    .expect("a point on the curve")
                    .is_torsion_free()
            })
            .count();
        assert!(dirty > 0);
    }

    struct Broken;

    impl Random for Broken {
        fn try_fill_bytes(&mut self, _: &mut [u8]) -> Result<(), snow::Error> {
            Err(snow::Error::Rng)
        }
    }

    #[test]
    fn the_kem_agrees_on_a_secret_and_refuses_a_malformed_key() {
        use snow::params::KemChoice;

        let mut rng = hidden().resolve_rng().unwrap();
        let mut ours = hidden().resolve_kem(&KemChoice::Kyber1024).unwrap();
        ours.generate(&mut *rng);
        let theirs = hidden().resolve_kem(&KemChoice::Kyber1024).unwrap();
        let (mut sent, mut received) = ([0; 32], [0; 32]);
        let mut ciphertext = vec![0; theirs.ciphertext_len()];
        theirs
            .encapsulate(ours.pubkey(), &mut sent, &mut ciphertext)
            .unwrap();
        ours.decapsulate(&ciphertext, &mut received).unwrap();
        assert_eq!(sent, received);
        assert_ne!(sent, [0; 32]);

        let out_of_range = vec![0xff; theirs.pub_len()];
        assert!(matches!(
            theirs.encapsulate(&out_of_range, &mut sent, &mut ciphertext),
            Err(snow::Error::Kem)
        ));
    }

    #[test]
    fn an_exchange_with_a_small_order_key_fails() {
        let resolver = hidden();
        let mut dh = snow::resolvers::CryptoResolver::resolve_dh(
            &resolver,
            &snow::params::DHChoice::Curve25519,
        )
        .unwrap();
        dh.set(&[7; 32]);
        let mut one = [0; 32];
        one[0] = 1;
        for key in [[0; 32], one] {
            assert!(matches!(dh.dh(&key, &mut [0; 32]), Err(snow::Error::Dh)));
        }
        let peer = MontgomeryPoint::mul_base_clamped([9; 32]).to_bytes();
        dh.dh(&peer, &mut [0; 32]).unwrap();
    }

    #[test]
    fn a_failing_random_source_fails_generation() {
        let resolver = hidden();
        let mut dh = snow::resolvers::CryptoResolver::resolve_dh(
            &resolver,
            &snow::params::DHChoice::Curve25519,
        )
        .unwrap();
        assert!(matches!(dh.generate(&mut Broken), Err(snow::Error::Rng)));
    }
}
