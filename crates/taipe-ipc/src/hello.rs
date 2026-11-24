use std::fmt;

use crate::Error;
use crate::frame::write_frame;

/// Identifies the incarnation a process belongs to, so that processes of
/// different incarnations refuse to talk.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct IncarnationId(pub [u8; 32]);

impl hex::FromHex for IncarnationId {
    type Error = hex::FromHexError;

    fn from_hex<T: AsRef<[u8]>>(hex: T) -> Result<Self, Self::Error> {
        <[u8; 32]>::from_hex(hex).map(Self)
    }
}

/// The first frame each end of a channel sends.
///
/// Encoded by hand rather than with postcard, so that two builds always
/// understand each other's hello and fail with [`Error::Mismatch`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Hello {
    pub incarnation: IncarnationId,
    pub protocol: String,
}

impl Hello {
    pub(crate) fn write(&self, out: &mut Vec<u8>, max: usize) -> Result<(), Error> {
        write_frame(out, max, |out| {
            out.extend_from_slice(&self.incarnation.0);
            out.extend_from_slice(self.protocol.as_bytes());
            Ok(())
        })
    }

    pub(crate) fn check(&self, payload: &[u8]) -> Result<(), Error> {
        if payload.strip_prefix(&self.incarnation.0[..]) == Some(self.protocol.as_bytes()) {
            return Ok(());
        }
        let received = payload
            .split_first_chunk::<32>()
            .and_then(|(incarnation, protocol)| {
                Some(Hello {
                    incarnation: IncarnationId(*incarnation),
                    protocol: std::str::from_utf8(protocol).ok()?.to_owned(),
                })
            });
        Err(Error::Mismatch {
            expected: self.clone(),
            received,
        })
    }
}

impl fmt::Display for Hello {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "protocol `{}` of incarnation ", self.protocol)?;
        self.incarnation
            .0
            .iter()
            .try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}
