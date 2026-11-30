use taipe_core::index::{DocId, TimeKey, Timestamp};
use taipe_core::log::Lsn;
use taipe_core::search::{After, Cursor, CursorAd, SealedCursor};
use taipe_wire::query::CursorKey;
use zeroize::Zeroizing;

fn key(byte: u8) -> CursorKey {
    CursorKey::new(Zeroizing::new([byte; CursorKey::LEN]))
}

fn cursor() -> Cursor {
    Cursor {
        lsn: Lsn(12),
        chain: *b"chainpfx",
        after: After::Newest(TimeKey {
            ts: Timestamp(-2),
            doc: DocId { lsn: Lsn(5), n: 6 },
        }),
        time: Some(Timestamp(7)..Timestamp(8)),
    }
}

const AD: CursorAd = CursorAd([3; 32]);

fn sealed() -> SealedCursor {
    key(9).seal([4; CursorKey::NONCE_LEN], &cursor(), &AD)
}

/// The ciphertext and tag, computed with libsodium through `PyNaCl`,
/// independently of the Rust crates:
///
/// ```python
/// import struct
/// from nacl.bindings import crypto_aead_xchacha20poly1305_ietf_encrypt as enc
/// pt = (struct.pack("<Q", 12) + b"chainpfx" + bytes([1]) + struct.pack("<q", -2)
///       + struct.pack("<Q", 5) + struct.pack("<I", 6) + bytes([1])
///       + struct.pack("<q", 7) + struct.pack("<q", 8))
/// print(enc(pt, bytes([3]) * 32, bytes([4]) * 24, bytes([9]) * 32).hex())
/// ```
const SEALED: &str = "f2cc9116621047c8b6d70dbc5bdc44ae6ec8c91652c774e3c9d116fc4c4cb99d\
                      321ef2844d7b87661d6eb256940d2bf39d06e8770615f2d4f0ef07139ef1a3ae\
                      60d3ce171e5a";

#[test]
fn a_cursor_seals_as_libsodium_does_after_its_nonce() {
    let mut expected = vec![4; CursorKey::NONCE_LEN];
    expected.extend(
        (0..SEALED.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&SEALED[at..at + 2], 16).unwrap()),
    );
    assert_eq!(sealed().as_bytes(), expected);
}

#[test]
fn a_sealed_cursor_opens_to_the_cursor_it_sealed() {
    assert_eq!(key(9).open(&sealed(), &AD), Some(cursor()));
}

#[test]
fn a_sealed_cursor_has_one_length_within_the_cap() {
    assert_eq!(CursorKey::SEALED_LEN, 94);
    let rank = Cursor {
        after: After::Rank(0),
        time: None,
        ..cursor()
    };
    let lengths = [
        sealed().as_bytes().len(),
        key(9).seal([0; 24], &rank, &AD).as_bytes().len(),
    ];
    assert_eq!(lengths, [CursorKey::SEALED_LEN; 2]);
}

#[test]
fn a_sealed_cursor_with_any_bit_flipped_does_not_open() {
    let bytes = sealed().as_bytes().to_vec();
    for bit in 0..bytes.len() * 8 {
        let mut flipped = bytes.clone();
        flipped[bit / 8] ^= 1 << (bit % 8);
        let flipped = SealedCursor::new(flipped.into()).unwrap();
        assert_eq!(key(9).open(&flipped, &AD), None, "bit {bit}");
    }
}

#[test]
fn a_sealed_cursor_shortened_or_extended_does_not_open() {
    let bytes = sealed().as_bytes().to_vec();
    for edited in [
        bytes[..bytes.len() - 1].to_vec(),
        [&bytes[..], &[0]].concat(),
    ] {
        let edited = SealedCursor::new(edited.into()).unwrap();
        assert_eq!(key(9).open(&edited, &AD), None);
    }
}

#[test]
fn a_sealed_cursor_does_not_open_under_another_key_or_associated_data() {
    assert_eq!(key(8).open(&sealed(), &AD), None);
    let mut other = AD;
    other.0[31] ^= 1;
    assert_eq!(key(9).open(&sealed(), &other), None);
}
