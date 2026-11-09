use strum::{EnumString, IntoStaticStr, VariantArray};

/// A process of the server, named as it is on the command line and in its
/// reports.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, EnumString, IntoStaticStr, VariantArray)]
#[strum(serialize_all = "kebab-case")]
pub enum Role {
    Starter,
    IngestFront,
    IngestWorker,
    IngestAcl,
    QueryFront,
    QueryWorker,
    QueryAcl,
    Indexer,
    Admin,
}

impl Role {
    #[must_use]
    pub fn name(self) -> &'static str {
        self.into()
    }
}
