/// Told that the work of a process goes on: each call is a beat of its
/// heartbeat.
pub trait Beat {
    fn beat(&self);
}

impl Beat for () {
    fn beat(&self) {}
}
