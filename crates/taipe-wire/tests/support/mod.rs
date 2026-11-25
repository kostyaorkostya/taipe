//! The keys of the connection a test's client and server share, and of the
//! worker that checks what its front forwards.

use taipe_wire::auth::{
    ConnectionId, ConnectionKeyRoot, ConnectionKeys, RequestKey, ResponseKey, VoucherKey,
    WorkerKeys,
};
use zeroize::Zeroizing;

pub const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);

pub fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([9; ConnectionKeyRoot::LEN]))
}

pub fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([8; VoucherKey::LEN]))
}

pub fn request_key() -> RequestKey {
    root().request_key(CONNECTION)
}

pub fn response_key() -> ResponseKey {
    root().response_key(CONNECTION)
}

pub fn connection_keys() -> ConnectionKeys {
    root().keys(CONNECTION)
}

pub fn worker_keys() -> WorkerKeys {
    WorkerKeys::new(voucher_key(), root())
}
