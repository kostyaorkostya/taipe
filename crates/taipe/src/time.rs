//! Times and durations as an agent writes them on the command line.

use std::str::FromStr;
use std::time::Duration;

use taipe_core::index::Timestamp;

/// A point in time: a while before now, or a time or a date, in UTC.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum When {
    Ago(Duration),
    At(jiff::Timestamp),
}

impl When {
    pub fn resolve(&self, now: jiff::Timestamp) -> Timestamp {
        let at = match self {
            Self::At(at) => *at,
            Self::Ago(ago) => jiff::SignedDuration::try_from(*ago)
                .ok()
                .and_then(|ago| now.checked_sub(ago).ok())
                .unwrap_or(jiff::Timestamp::MIN),
        };
        Timestamp(at.as_millisecond())
    }
}

impl FromStr for When {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        if let Ok(ago) = parse_duration(text) {
            return Ok(Self::Ago(ago));
        }
        if let Ok(at) = text.parse::<jiff::Timestamp>() {
            return Ok(Self::At(at));
        }
        if let Ok(date) = text.parse::<jiff::civil::Date>()
            && let Ok(at) = date.to_zoned(jiff::tz::TimeZone::UTC)
        {
            return Ok(Self::At(at.timestamp()));
        }
        Err(format!(
            "{text:?} is neither a while ago, such as 90m, 2h or 7d, nor a time such as \
             2026-11-09 or 2026-11-09T14:30:00Z"
        ))
    }
}

/// Parses a whole number of seconds, minutes, hours, days or weeks, such as
/// `90s`, `15m`, `2h`, `7d` or `2w`.
pub fn parse_duration(text: &str) -> Result<Duration, String> {
    let invalid = || format!("{text:?} is not a duration such as 500ms, 90s, 15m, 2h, 7d or 2w");
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(invalid)?;
    let (count, unit) = text.split_at(split);
    let count: u64 = count.parse().map_err(|_| invalid())?;
    let unit = match unit {
        "ms" => return Ok(Duration::from_millis(count)),
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        "w" => 7 * 24 * 60 * 60,
        _ => return Err(invalid()),
    };
    count
        .checked_mul(unit)
        .map(Duration::from_secs)
        .ok_or_else(invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> jiff::Timestamp {
        "2026-11-09T12:00:00Z".parse().unwrap()
    }

    fn resolved(text: &str) -> i64 {
        text.parse::<When>().unwrap().resolve(now()).0
    }

    #[test]
    fn a_while_ago_counts_back_from_now() {
        let now = now().as_millisecond();
        assert_eq!(resolved("90s"), now - 90_000);
        assert_eq!(resolved("2h"), now - 2 * 3_600_000);
        assert_eq!(resolved("7d"), now - 7 * 86_400_000);
        assert_eq!(resolved("1w"), now - 7 * 86_400_000);
    }

    #[test]
    fn a_time_or_a_date_is_utc() {
        let at = |text: &str| text.parse::<jiff::Timestamp>().unwrap().as_millisecond();
        assert_eq!(resolved("2026-11-01"), at("2026-11-01T00:00:00Z"));
        assert_eq!(
            resolved("2026-11-01T08:30:00+02:00"),
            at("2026-11-01T06:30:00Z")
        );
    }

    #[test]
    fn far_back_is_the_earliest_time() {
        assert_eq!(
            resolved("99999999999w"),
            jiff::Timestamp::MIN.as_millisecond()
        );
    }

    #[test]
    fn refuses_what_is_neither() {
        for text in [
            "",
            "7",
            "d",
            "7y",
            "-7d",
            "yesterday",
            "18446744073709551615w",
        ] {
            assert!(text.parse::<When>().is_err(), "{text}");
        }
    }

    #[test]
    fn durations_take_milliseconds_too() {
        assert_eq!(parse_duration("500ms"), Ok(Duration::from_millis(500)));
        assert_eq!(parse_duration("3s"), Ok(Duration::from_secs(3)));
    }
}
