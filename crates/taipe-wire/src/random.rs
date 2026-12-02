use std::sync::Arc;

/// A source of random bytes.
pub trait Random {
    /// Fills `bytes` with random bytes.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] if the source cannot.
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError>;
}

#[derive(Debug, thiserror::Error)]
#[error("cannot draw random bytes: {0}")]
pub struct RandomError(pub String);

/// The operating system's random source.
pub struct OsRandom;

impl Random for OsRandom {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        getrandom::fill(bytes).map_err(|error| RandomError(error.to_string()))
    }
}

impl<R: Random + ?Sized> Random for Arc<R> {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        (**self).fill(bytes)
    }
}
