//! Times and durations as an agent writes them on the command line, in
//! jiff's formats.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use jiff::fmt::friendly::SpanParser;
use jiff::tz::TimeZone;
use jiff::{Span, Timestamp, civil};

/// A point in time: a while before now, such as `7d` or `3 days ago`, or a
/// time or date, in UTC unless it names an offset.
#[derive(Clone, Debug)]
pub enum When {
    Ago(Span),
    At(Timestamp),
}

impl PartialEq for When {
    /// Compares spans unit by unit, as written: `1h` is not `60m`.
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Ago(ago), Self::Ago(other)) => ago.fieldwise() == other.fieldwise(),
            (Self::At(at), Self::At(other)) => at == other,
            _ => false,
        }
    }
}

impl When {
    /// Returns the time this names, in milliseconds since the Unix epoch,
    /// counting a while ago back from `now`.
    pub fn resolve(&self, now: Timestamp) -> taipe_core::index::Timestamp {
        let at = match self {
            Self::At(at) => *at,
            Self::Ago(ago) => now
                .to_zoned(TimeZone::UTC)
                .checked_sub(*ago)
                .map_or(Timestamp::MIN, |at| at.timestamp()),
        };
        taipe_core::index::Timestamp(at.as_millisecond())
    }
}

impl FromStr for When {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        if let Ok(ago) = text.parse::<Span>() {
            return Ok(Self::Ago(ago.abs()));
        }
        if let Ok(at) = text.parse::<Timestamp>() {
            return Ok(Self::At(at));
        }
        if let Ok(at) = text
            .parse::<civil::DateTime>()
            .and_then(|at| at.to_zoned(TimeZone::UTC))
        {
            return Ok(Self::At(at.timestamp()));
        }
        Err(format!(
            "{text:?} is neither a while ago, such as 90m, 2h or 7d, nor a time such as \
             2026-11-09 or 2026-11-09T14:30Z"
        ))
    }
}

impl fmt::Display for When {
    /// Writes what [`FromStr`] reads back as the same.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ago(ago) => write!(f, "{ago:#}"),
            Self::At(at) => write!(f, "{at}"),
        }
    }
}

/// Parses a duration as the server's configuration writes one, such as
/// `500ms`, `3s` or `1m 30s`.
pub fn parse_duration(text: &str) -> Result<Duration, String> {
    SpanParser::new()
        .parse_unsigned_duration(text)
        .map_err(|error| format!("{text:?} is not a duration such as 500ms or 3s: {error}"))
}

/// Writes `duration` as [`parse_duration`] reads it.
pub fn duration(duration: Duration) -> String {
    let duration = jiff::SignedDuration::try_from(duration).unwrap_or(jiff::SignedDuration::MAX);
    format!("{duration:#}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> Timestamp {
        "2026-11-09T12:00:00Z".parse().unwrap()
    }

    fn resolved(text: &str) -> i64 {
        text.parse::<When>().unwrap().resolve(now()).0
    }

    fn at(text: &str) -> i64 {
        text.parse::<Timestamp>().unwrap().as_millisecond()
    }

    #[test]
    fn a_while_ago_counts_back_from_now() {
        let now = now().as_millisecond();
        assert_eq!(resolved("90s"), now - 90_000);
        assert_eq!(resolved("2h"), now - 2 * 3_600_000);
        assert_eq!(resolved("7d"), now - 7 * 86_400_000);
        assert_eq!(resolved("1w"), now - 7 * 86_400_000);
        assert_eq!(resolved("3 days ago"), now - 3 * 86_400_000);
        assert_eq!(resolved("1 month"), at("2026-10-09T12:00:00Z"));
    }

    #[test]
    fn a_time_or_date_without_an_offset_is_utc() {
        assert_eq!(resolved("2026-11-01"), at("2026-11-01T00:00:00Z"));
        assert_eq!(resolved("2026-11-09T14:30"), at("2026-11-09T14:30:00Z"));
        assert_eq!(
            resolved("2026-11-01T08:30:00+02:00"),
            at("2026-11-01T06:30:00Z")
        );
    }

    #[test]
    fn far_back_is_the_earliest_time() {
        assert_eq!(resolved("19998y"), Timestamp::MIN.as_millisecond());
    }

    #[test]
    fn refuses_what_is_neither() {
        for text in ["", "7", "d", "yesterday", "2026-13-01"] {
            assert!(text.parse::<When>().is_err(), "{text}");
        }
    }

    #[test]
    fn what_is_written_reads_back_the_same() {
        for text in [
            "7d",
            "1w",
            "3 days ago",
            "2h 30m",
            "2026-11-09",
            "2026-11-09T14:30+02:00",
        ] {
            let when = text.parse::<When>().unwrap();
            assert_eq!(when.to_string().parse::<When>(), Ok(when), "{text}");
        }
    }

    #[test]
    fn durations_are_written_as_the_server_configuration_writes_them() {
        assert_eq!(parse_duration("500ms"), Ok(Duration::from_millis(500)));
        assert_eq!(parse_duration("1m 30s"), Ok(Duration::from_secs(90)));
        assert!(parse_duration("-3s").is_err());
        let written = duration(Duration::from_millis(1500));
        assert_eq!(parse_duration(&written), Ok(Duration::from_millis(1500)));
    }
}
