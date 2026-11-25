//! The keys a test's processes share, as the starter hands them out at a
//! group's start.

use taipe_wire::auth::{ConnectionKeyRoot, TicketKey, VoucherKey};
use zeroize::Zeroizing;

/// The ticket key a test's key holder and ACL server share.
pub fn ticket_key() -> TicketKey {
    TicketKey::new(Zeroizing::new([5; TicketKey::LEN]))
}

/// The root a test's key holder and worker derive connection keys from.
pub fn connection_key_root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN]))
}

/// The voucher key a test's ACL server and worker share.
pub fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([4; VoucherKey::LEN]))
}
