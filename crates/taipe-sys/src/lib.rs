//! The server's unsafe code, behind safe types: memory its processes share,
//! the descriptors they inherit, the starter's signals, the cgroup each
//! process joins and the sandbox each narrows itself to.
#![allow(unsafe_code)]

mod cgroup;
mod inherit;
mod sandbox;
mod signal;

pub use cgroup::JoinCgroup;
pub use inherit::{InheritError, Inherited};
pub use sandbox::{Enforced, Sandbox, SandboxError, Syscalls, Tree};
pub use signal::SignalFd;

use std::io;
use std::ops::Deref;
use std::os::fd::AsFd;
use std::os::fd::OwnedFd;
use std::ptr::{self, NonNull};
use std::sync::atomic::AtomicU64;

use rustix::fs::{
    MemfdFlags, SealFlags, fcntl_add_seals, fcntl_get_seals, fstat, ftruncate, memfd_create,
};
use rustix::mm::{MapFlags, ProtFlags, mmap, munmap};

const SEALS: SealFlags = SealFlags::SHRINK
    .union(SealFlags::GROW)
    .union(SealFlags::SEAL);

/// A table of `AtomicU64` slots in a memfd, which every process that maps it
/// shares. Processes reach it only through atomics, and a slot holds whatever
/// any of them stored, so a reader trusts no value it loads.
pub struct SharedTable {
    slots: NonNull<AtomicU64>,
    len: usize,
}

impl SharedTable {
    /// Returns a memfd holding `len` zeroed slots, sealed so that its size
    /// never changes: a process that shrank it would make the next access of
    /// every process mapping it fault (`SIGBUS`, mmap(2)).
    ///
    /// # Errors
    ///
    /// Returns the error of creating, sizing or sealing the memfd.
    pub fn create(len: usize) -> io::Result<OwnedFd> {
        let fd = memfd_create(
            "taipe-table",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )?;
        ftruncate(&fd, size(len)?)?;
        fcntl_add_seals(&fd, SEALS)?;
        Ok(fd)
    }

    /// Maps the table of `len` slots in `fd`, made by
    /// [`create`](Self::create).
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidData`] if `fd` is not sealed against
    /// resizing or does not hold `len` slots, and the error of mapping it.
    pub fn map(fd: impl AsFd, len: usize) -> io::Result<Self> {
        let fd = fd.as_fd();
        if !fcntl_get_seals(fd)?.contains(SEALS) {
            return Err(invalid("the table is not sealed against resizing"));
        }
        let size = size(len)?;
        if u64::try_from(fstat(fd)?.st_size).ok() != Some(size) || len == 0 {
            return Err(invalid("the table does not hold the slots asked for"));
        }
        let bytes = usize::try_from(size).map_err(|_| invalid("the table is too large"))?;
        // SAFETY: a new shared mapping of the whole file, at an address the
        // kernel picks, so it aliases no Rust allocation.
        let mapped = unsafe {
            mmap(
                ptr::null_mut(),
                bytes,
                ProtFlags::READ | ProtFlags::WRITE,
                MapFlags::SHARED,
                fd,
                0,
            )?
        };
        let slots = NonNull::new(mapped.cast()).ok_or_else(|| invalid("mapped at null"))?;
        Ok(Self { slots, len })
    }
}

impl Deref for SharedTable {
    type Target = [AtomicU64];

    fn deref(&self) -> &[AtomicU64] {
        // SAFETY: `slots` maps `len` slots read-write until `self` drops; the
        // mapping is page-aligned, so aligned for `AtomicU64`, and its seals
        // keep the file from shrinking under it. Other processes write it,
        // which `AtomicU64`'s interior mutability allows.
        unsafe { std::slice::from_raw_parts(self.slots.as_ptr(), self.len) }
    }
}

impl Drop for SharedTable {
    fn drop(&mut self) {
        // SAFETY: the mapping is this table's own, and no reference into it
        // outlives `self`.
        let _ = unsafe { munmap(self.slots.as_ptr().cast(), self.len * 8) };
    }
}

// SAFETY: the table is reached only as `[AtomicU64]`, which is `Send` and
// `Sync`; the pointer is what keeps them from being derived.
unsafe impl Send for SharedTable {}
// SAFETY: as for `Send`.
unsafe impl Sync for SharedTable {}

fn size(len: usize) -> io::Result<u64> {
    len.checked_mul(size_of::<AtomicU64>())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| invalid("the table is too large"))
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use rustix::fs::{MemfdFlags, ftruncate, memfd_create};

    use super::*;

    #[test]
    fn two_maps_of_one_table_see_each_others_stores() {
        let fd = SharedTable::create(16).unwrap();
        let writer = SharedTable::map(&fd, 16).unwrap();
        let reader = SharedTable::map(&fd, 16).unwrap();
        assert!(reader.iter().all(|slot| slot.load(Ordering::Relaxed) == 0));
        writer[3].store(42, Ordering::Relaxed);
        assert_eq!(reader[3].load(Ordering::Relaxed), 42);
        assert_eq!(reader.len(), 16);
    }

    #[test]
    fn a_table_cannot_be_resized() {
        let fd = SharedTable::create(16).unwrap();
        let _mapped = SharedTable::map(&fd, 16).unwrap();
        assert!(ftruncate(&fd, 0).is_err());
        assert!(ftruncate(&fd, 1 << 20).is_err());
    }

    #[test]
    fn an_unsealed_memfd_is_refused() {
        let fd = memfd_create("unsealed", MemfdFlags::CLOEXEC).unwrap();
        ftruncate(&fd, 128).unwrap();
        let refused = SharedTable::map(&fd, 16).err().unwrap();
        assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn a_table_of_another_size_is_refused() {
        let fd = SharedTable::create(16).unwrap();
        for len in [0, 8, 32] {
            let refused = SharedTable::map(&fd, len).err().unwrap();
            assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
        }
    }
}
