use chacha20poly1305::aead::AeadInPlace;
use chacha20poly1305::{KeyInit, XChaCha20Poly1305};
use proptest::prelude::*;
use taipe_core::registry::PublicKey;
use taipe_wire::auth::{ConnectionId, Listener, Ticket, TicketKey, Unopened};
use taipe_wire::noise::Hello;
use zeroize::Zeroizing;

fn key(byte: u8) -> TicketKey {
    TicketKey::new(Zeroizing::new([byte; TicketKey::LEN]))
}

fn hello() -> Hello {
    Hello {
        key: PublicKey([1; 32]),
        timestamp: jiff::Timestamp::from_nanosecond(1_800_000_000_123_456_789).unwrap(),
        hash: [2; 32],
        server: [3; 32],
    }
}

fn ticket() -> Ticket {
    Ticket::seal(
        &key(9),
        [4; Ticket::NONCE_LEN],
        ConnectionId([5; 16]),
        Listener::Ingest,
        0x0102_0304_0506_0708,
        &hello(),
    )
}

#[test]
fn a_ticket_opens_to_the_hello_it_sealed() {
    assert_eq!(ticket().open(&key(9)), Ok(hello()));
}

#[test]
fn a_ticket_carries_its_connection_listener_and_mint_time_in_the_clear() {
    let ticket = ticket();
    assert_eq!(ticket.connection, ConnectionId([5; 16]));
    assert_eq!(ticket.listener, Listener::Ingest);
    assert_eq!(ticket.minted, 0x0102_0304_0506_0708);
    assert_eq!(ticket.nonce, [4; Ticket::NONCE_LEN]);
}

#[test]
fn a_ticket_seals_its_hello_out_of_sight() {
    let sealed = ticket().sealed;
    assert_eq!(sealed.len(), 32 + 8 + 32 + 32 + 16);
    for field in [[1; 32], [2; 32], [3; 32]] {
        assert!(!sealed.windows(32).any(|window| window == field));
    }
    let timestamp = 1_800_000_000_123_456_789_u64.to_le_bytes();
    assert!(!sealed.windows(8).any(|window| window == timestamp));
}

#[test]
fn a_ticket_is_xchacha20_poly1305_over_its_fields_as_the_layout_lays_them_out() {
    let minted = 0x0102_0304_0506_0708_u64;
    let mut ad = b"taipe ticket v1".to_vec();
    ad.extend_from_slice(&[5; 16]);
    ad.push(0);
    ad.extend_from_slice(&minted.to_le_bytes());
    let mut sealed = [1; 32].to_vec();
    sealed.extend_from_slice(&1_800_000_000_123_456_789_u64.to_le_bytes());
    sealed.extend_from_slice(&[2; 32]);
    sealed.extend_from_slice(&[3; 32]);
    let tag = XChaCha20Poly1305::new(&[9; 32].into())
        .encrypt_in_place_detached(&[4; 24].into(), &ad, &mut sealed)
        .unwrap();
    sealed.extend_from_slice(&tag);
    assert_eq!(ticket().sealed, sealed);
}

/// Computed with libsodium through `PyNaCl`, independently of the Rust
/// crates:
///
/// ```python
/// import struct
/// from nacl.bindings import crypto_aead_xchacha20poly1305_ietf_encrypt as enc
/// ad = b"taipe ticket v1" + bytes([5]) * 16 + bytes([0]) + struct.pack("<Q", 0x0102030405060708)
/// pt = (bytes([1]) * 32 + struct.pack("<Q", 1_800_000_000_123_456_789)
///       + bytes([2]) * 32 + bytes([3]) * 32)
/// print(enc(pt, ad, bytes([4]) * 24, bytes([9]) * 32).hex())
/// ```
const SEALED: &str = "ffcd9017631146c9d4be6dd434ad23d76e3737e8ac398a1d37d517fd4d4db89c\
                      27d5fd1f3b987a7e1f6cb054960f21f19f04ea750417aba1d77fea3599b6cba0\
                      2097cfcc4a15a6e7f885e4a7af302a1cbaf433fded01ae9be3d43afebe097de2\
                      2504c6cf6d4d8387f558526073fb9200f6b461ad1fe44379";

#[test]
fn a_ticket_seals_as_libsodium_does() {
    let expected: Vec<u8> = (0..SEALED.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&SEALED[at..at + 2], 16).unwrap())
        .collect();
    assert_eq!(ticket().sealed, expected);
}

#[test]
fn a_ticket_does_not_open_under_another_key() {
    assert_eq!(ticket().open(&key(8)), Err(Unopened));
}

#[test]
fn a_ticket_for_another_connection_listener_or_time_does_not_open() {
    let mut other = ticket();
    other.connection.0[15] ^= 1;
    assert_eq!(other.open(&key(9)), Err(Unopened));
    let mut other = ticket();
    other.listener = Listener::Query;
    assert_eq!(other.open(&key(9)), Err(Unopened));
    let mut other = ticket();
    other.minted += 1;
    assert_eq!(other.open(&key(9)), Err(Unopened));
}

#[test]
fn a_ticket_cut_or_lengthened_does_not_open() {
    for len in [0, 15, 16, 119] {
        let mut other = ticket();
        other.sealed.truncate(len);
        assert_eq!(other.open(&key(9)), Err(Unopened), "{len}");
    }
    let mut other = ticket();
    other.sealed.push(0);
    assert_eq!(other.open(&key(9)), Err(Unopened));
}

proptest! {
    #[test]
    fn a_ticket_with_any_bit_of_its_nonce_or_sealed_bytes_flipped_does_not_open(
        at in 0..Ticket::NONCE_LEN + 120,
        bit in 0..8_u8,
    ) {
        let mut other = ticket();
        if let Some(byte) = other.nonce.get_mut(at) {
            *byte ^= 1 << bit;
        } else {
            other.sealed[at - Ticket::NONCE_LEN] ^= 1 << bit;
        }
        prop_assert_eq!(other.open(&key(9)), Err(Unopened));
    }
}
