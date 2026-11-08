//! Noise: the handshake and transport under the message layer, with
//! ephemeral keys sent as Elligator2 representatives.

mod handshake;
mod resolver;
mod transport;

pub use handshake::{ClientHandshake, HandshakeError, Hello, ServerHandshake};
pub use transport::{Transport, TransportError};

/// Length of an X25519 key.
pub const KEY_LEN: usize = 32;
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

    fn draw(&self) -> Result<usize, getrandom::Error> {
        Ok(usize::try_from(getrandom::u32()? % self.0).expect("a u32 fits usize"))
    }
}

#[cfg(test)]
mod tests {
    use curve25519_dalek::MontgomeryPoint;
    use snow::types::Random;
    use snow::{Builder, HandshakeState};

    use super::resolver::{HiddenResolver, RepresentativeSlot};

    const PARAMS: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";
    const PROLOGUE: &[u8] = b"taipe/test/1";

    struct Peer {
        handshake: HandshakeState,
        slot: Option<RepresentativeSlot>,
    }

    fn builder(slot: Option<&RepresentativeSlot>) -> Builder<'static> {
        let params = PARAMS.parse().unwrap();
        match slot {
            Some(slot) => {
                Builder::with_resolver(params, Box::new(HiddenResolver::new(slot.clone())))
            }
            None => Builder::new(params),
        }
    }

    /// Returns an initiator and a responder, each hidden or stock.
    fn peers(hide_initiator: bool, hide_responder: bool) -> (Peer, Peer) {
        let server = Builder::new(PARAMS.parse().unwrap())
            .generate_keypair()
            .unwrap();
        let client = Builder::new(PARAMS.parse().unwrap())
            .generate_keypair()
            .unwrap();
        let initiator_slot = hide_initiator.then(RepresentativeSlot::default);
        let responder_slot = hide_responder.then(RepresentativeSlot::default);
        let initiator = builder(initiator_slot.as_ref())
            .prologue(PROLOGUE)
            .unwrap()
            .local_private_key(&client.private)
            .unwrap()
            .remote_public_key(&server.public)
            .unwrap()
            .build_initiator()
            .unwrap();
        let responder = builder(responder_slot.as_ref())
            .prologue(PROLOGUE)
            .unwrap()
            .local_private_key(&server.private)
            .unwrap()
            .build_responder()
            .unwrap();
        (
            Peer {
                handshake: initiator,
                slot: initiator_slot,
            },
            Peer {
                handshake: responder,
                slot: responder_slot,
            },
        )
    }

    /// Sends one handshake message from `from` to `to` as the wire carries it:
    /// a hidden sender's point replaced by its representative, decoded back to
    /// the point before the receiver reads it.
    fn send(from: &mut Peer, to: &mut Peer) {
        let mut message = vec![0; 1024];
        let len = from
            .handshake
            .write_message(b"payload", &mut message)
            .unwrap();
        message.truncate(len);
        if let Some(slot) = &from.slot {
            let representative = slot.take().expect("an ephemeral key was generated");
            assert_eq!(
                elligator2::from_representative(&representative),
                message[..32],
                "the representative decodes to the point snow wrote"
            );
            let point = elligator2::from_representative(&representative);
            message[..32].copy_from_slice(&point);
        }
        let mut payload = vec![0; 1024];
        let len = to.handshake.read_message(&message, &mut payload).unwrap();
        assert_eq!(&payload[..len], b"payload");
    }

    fn complete(hide_initiator: bool, hide_responder: bool) {
        let (mut initiator, mut responder) = peers(hide_initiator, hide_responder);
        send(&mut initiator, &mut responder);
        send(&mut responder, &mut initiator);
        assert_eq!(
            initiator.handshake.get_handshake_hash(),
            responder.handshake.get_handshake_hash()
        );
        let mut initiator = initiator.handshake.into_transport_mode().unwrap();
        let mut responder = responder.handshake.into_transport_mode().unwrap();
        let mut sealed = vec![0; 64];
        let len = initiator.write_message(b"data", &mut sealed).unwrap();
        let mut opened = vec![0; 64];
        let len = responder.read_message(&sealed[..len], &mut opened).unwrap();
        assert_eq!(&opened[..len], b"data");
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

    fn generated(count: usize) -> Vec<([u8; 32], [u8; 32])> {
        let slot = RepresentativeSlot::default();
        let resolver = HiddenResolver::new(slot.clone());
        let mut rng = snow::resolvers::CryptoResolver::resolve_rng(&resolver).unwrap();
        (0..count)
            .map(|_| {
                let mut dh = snow::resolvers::CryptoResolver::resolve_dh(
                    &resolver,
                    &snow::params::DHChoice::Curve25519,
                )
                .unwrap();
                dh.generate(&mut *rng).unwrap();
                let point = <[u8; 32]>::try_from(dh.pubkey()).unwrap();
                (point, slot.take().unwrap())
            })
            .collect()
    }

    #[test]
    fn representatives_fill_their_high_bits() {
        let keys = generated(256);
        for bit in [6, 7] {
            let set = keys
                .iter()
                .filter(|(_, representative)| representative[31] >> bit & 1 == 1)
                .count();
            assert!(set > 0 && set < keys.len(), "bit {bit} set in {set} of 256");
        }
    }

    #[test]
    fn generated_points_are_not_all_of_prime_order() {
        let dirty = generated(64)
            .iter()
            .filter(|(point, _)| {
                !MontgomeryPoint(*point)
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
        use snow::resolvers::CryptoResolver;

        let resolver = HiddenResolver::new(RepresentativeSlot::default());
        let mut rng = resolver.resolve_rng().unwrap();
        let mut ours = resolver.resolve_kem(&KemChoice::Kyber1024).unwrap();
        ours.generate(&mut *rng);
        let theirs = resolver.resolve_kem(&KemChoice::Kyber1024).unwrap();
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
        let resolver = HiddenResolver::new(RepresentativeSlot::default());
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
        let resolver = HiddenResolver::new(RepresentativeSlot::default());
        let mut dh = snow::resolvers::CryptoResolver::resolve_dh(
            &resolver,
            &snow::params::DHChoice::Curve25519,
        )
        .unwrap();
        assert!(matches!(dh.generate(&mut Broken), Err(snow::Error::Rng)));
    }
}
