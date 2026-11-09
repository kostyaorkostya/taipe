//! Where taipe's processes report, each by the name of its role, such as
//! `ingest-front` or `collector`: to the journal over its native protocol
//! when standard error is the journal, as JSON lines on standard error
//! otherwise.

use std::env;
use std::fmt;
use std::io;
use std::path::Path;

use serde::Deserialize;
use tracing::level_filters::LevelFilter;
use tracing::{Event, Subscriber, warn};
use tracing_subscriber::fmt::format::{self, Writer};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::{SubscriberInitExt, TryInitError};
use tracing_subscriber::{Layer, registry};

/// The `log` section of the configuration.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    #[serde(default)]
    pub format: LogFormat,
    #[serde(default)]
    pub level: LogLevel,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// The journal if standard error is connected to it, else JSON.
    #[default]
    Auto,
    Journald,
    Json,
}

/// The least severe level reported.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

impl From<LogLevel> for LevelFilter {
    fn from(level: LogLevel) -> Self {
        match level {
            LogLevel::Error => Self::ERROR,
            LogLevel::Warn => Self::WARN,
            LogLevel::Info => Self::INFO,
            LogLevel::Debug => Self::DEBUG,
            LogLevel::Trace => Self::TRACE,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error("cannot reach the journal: {0}")]
    Journald(io::Error),
    #[error(transparent)]
    Init(#[from] TryInitError),
}

/// Where a process reports.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Sink {
    Journal,
    Stderr,
}

impl Sink {
    /// Returns the socket the process sends its reports to, if any: for the
    /// journal, the one journald reads native messages from
    /// (<https://systemd.io/JOURNAL_NATIVE_PROTOCOL/>).
    #[must_use]
    pub fn socket(self) -> Option<&'static Path> {
        match self {
            Self::Journal => Some(Path::new("/run/systemd/journal/socket")),
            Self::Stderr => None,
        }
    }
}

impl LogConfig {
    /// Makes this process report as `role`, at `level` and in `format`, and
    /// returns where. With [`LogFormat::Auto`], a journal that cannot be
    /// reached is reported, in JSON.
    ///
    /// # Errors
    ///
    /// Returns [`LogError::Journald`] if the format is
    /// [`LogFormat::Journald`] and the journal cannot be reached, and
    /// [`LogError::Init`] if the process already reports elsewhere.
    pub fn init(self, role: &'static str) -> Result<Sink, LogError> {
        let filter = LevelFilter::from(self.level);
        let (journal, unreachable) = match self.format {
            LogFormat::Journald => (
                Some(Self::journald(role).map_err(LogError::Journald)?),
                None,
            ),
            LogFormat::Auto if stderr_is_journal() => match Self::journald(role) {
                Ok(journal) => (Some(journal), None),
                Err(error) => (None, Some(error)),
            },
            LogFormat::Auto | LogFormat::Json => (None, None),
        };
        if let Some(journal) = journal {
            registry().with(journal.with_filter(filter)).try_init()?;
            return Ok(Sink::Journal);
        }
        registry()
            .with(Self::json(role).with_filter(filter))
            .try_init()?;
        if let Some(error) = unreachable {
            warn!(%error, "cannot reach the journal, reporting on standard error");
        }
        Ok(Sink::Stderr)
    }

    fn journald(role: &'static str) -> io::Result<tracing_journald::Layer> {
        Ok(tracing_journald::layer()?
            .with_syslog_identifier(format!("taipe-{role}"))
            .with_custom_fields([("ROLE", role)]))
    }

    fn json<S>(role: &'static str) -> impl Layer<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        tracing_subscriber::fmt::layer()
            .json()
            .event_format(WithRole {
                json: format::format().json(),
                role,
            })
            .with_writer(io::stderr)
    }
}

/// Reports that this process failed with `error`, as its configured reports
/// say once they are set up, or else as a line of text on standard error,
/// since no format is known before the configuration is read.
pub fn report_failure(role: &'static str, failed: &str, error: &dyn fmt::Display) {
    if tracing::dispatcher::has_been_set() {
        tracing::error!(%error, "{failed}");
    } else {
        eprintln!("taipe-{role}: {failed}: {error}");
    }
}

/// Returns whether standard error is the stream `$JOURNAL_STREAM` names,
/// which systemd.exec(5) says to check rather than that it is set.
fn stderr_is_journal() -> bool {
    let Some(stream) = env::var_os("JOURNAL_STREAM") else {
        return false;
    };
    let Some(named) = stream.to_str().and_then(journal_stream) else {
        return false;
    };
    rustix::fs::fstat(io::stderr()).is_ok_and(|stderr| (stderr.st_dev, stderr.st_ino) == named)
}

/// Parses `$JOURNAL_STREAM`, the device and inode of the journal's stream
/// separated by a colon.
fn journal_stream(value: &str) -> Option<(u64, u64)> {
    let (dev, ino) = value.split_once(':')?;
    Some((dev.parse().ok()?, ino.parse().ok()?))
}

/// The JSON event format with the process's role as each line's first field.
struct WithRole<F> {
    json: F,
    role: &'static str,
}

impl<S, N, F> FormatEvent<S, N> for WithRole<F>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
    F: FormatEvent<S, N>,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut line = String::new();
        self.json.format_event(ctx, Writer::new(&mut line), event)?;
        let fields = line.strip_prefix('{').ok_or(fmt::Error)?;
        write!(writer, "{{\"role\":\"{}\",{fields}", self.role)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use tracing::info;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);

    impl Write for Lines {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Lines {
        type Writer = Self;

        fn make_writer(&'a self) -> Self {
            self.clone()
        }
    }

    #[test]
    fn a_json_line_starts_with_the_role_and_keeps_the_event() {
        let lines = Lines::default();
        let subscriber = registry().with(
            tracing_subscriber::fmt::layer()
                .json()
                .event_format(WithRole {
                    json: format::format().json(),
                    role: "query-worker",
                })
                .with_writer(lines.clone()),
        );
        tracing::subscriber::with_default(subscriber, || {
            info!(topic = "t", lsn = 7, "indexed");
        });
        let written = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
        assert!(written.ends_with('\n'), "{written}");
        assert!(
            written.starts_with("{\"role\":\"query-worker\","),
            "{written}"
        );
        let line: serde_json::Value = serde_json::from_str(&written).unwrap();
        assert_eq!(line["level"], "INFO");
        assert_eq!(line["fields"]["message"], "indexed");
        assert_eq!(line["fields"]["lsn"], 7);
    }

    #[test]
    fn journal_stream_is_a_device_and_an_inode() {
        assert_eq!(journal_stream("8:12345"), Some((8, 12345)));
        assert_eq!(journal_stream("8"), None);
        assert_eq!(journal_stream("8:x"), None);
        assert_eq!(journal_stream(""), None);
    }
}
