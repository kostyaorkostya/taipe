//! Times as an agent writes them on the command line, in jiff's formats.

use std::fmt;
use std::str::FromStr;

use jiff::tz::TimeZone;
use jiff::{Span, Timestamp, civil};

/// A point in time: a while before now, such as `7d` or `3 days ago`, or a
/// time or date, in UTC unless it names an offset.
#[derive(Clone, Debug)]
pub struct When(Kind);

#[derive(Clone, Debug)]
enum Kind {
    Ago(Span),
    At(Timestamp),
}

impl PartialEq for When {
    /// Compares spans unit by unit, as written: `1h` is not `60m`.
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Kind::Ago(ago), Kind::Ago(other)) => ago.fieldwise() == other.fieldwise(),
            (Kind::At(at), Kind::At(other)) => at == other,
            _ => false,
        }
    }
}

impl When {
    /// Returns a relative point in time `span` before now, or `None` if `span`
    /// is negative.
    #[cfg(test)]
    pub(crate) fn ago(span: Span) -> Option<Self> {
        (!span.is_negative()).then_some(Self(Kind::Ago(span)))
    }

    #[cfg(test)]
    pub(crate) fn at(at: Timestamp) -> Self {
        Self(Kind::At(at))
    }

    /// Returns the time this names, in milliseconds since the Unix epoch,
    /// counting a while ago back from `now`.
    pub fn resolve(&self, now: Timestamp) -> taipe_core::index::Timestamp {
        let at = match self.0 {
            Kind::At(at) => at,
            Kind::Ago(ago) => now
                .to_zoned_datetime(TimeZone::UTC)
                .checked_sub(ago)
                .map_or(Timestamp::MIN, |at| at.timestamp()),
        };
        taipe_core::index::Timestamp(at.as_millisecond())
    }
}

impl FromStr for When {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let trimmed = text.trim();
        if !trimmed.starts_with(['-', '+'])
            && let Ok(ago) = text.parse::<Span>()
            && (!ago.is_negative() || trimmed.ends_with("ago"))
        {
            return Ok(Self(Kind::Ago(ago.abs())));
        }
        if let Ok(at) = text.parse::<Timestamp>() {
            return Ok(Self(Kind::At(at)));
        }
        if let Ok(at) = text
            .parse::<civil::DateTime>()
            .and_then(|at| at.to_zoned_datetime(TimeZone::UTC))
        {
            return Ok(Self(Kind::At(at.timestamp())));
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
        match self.0 {
            Kind::Ago(ago) => write!(f, "{ago:#}"),
            Kind::At(at) => write!(f, "{at}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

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
        assert_eq!(resolved("PT5M"), now - 5 * 60_000);
        assert_eq!(resolved("3 days ago"), resolved("3d"));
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
    fn refuses_signed_durations() {
        for text in [
            "-5m",
            "+5m",
            " -5m",
            "-PT5M",
            "+PT5M",
            "-3 days ago",
            "+3 days ago",
            "1h -30m",
            "P-5D",
        ] {
            assert!(text.parse::<When>().is_err(), "{text}");
        }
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
            "0s",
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
    fn ago_rejects_negative_spans_and_accepts_non_negative() {
        for negative in [
            Span::new().years(-1),
            Span::new().days(-1),
            Span::new().seconds(-1),
            Span::new().nanoseconds(-1),
        ] {
            assert_eq!(When::ago(negative), None, "{negative:#}");
        }

        let zero = When::ago(Span::new()).unwrap();
        assert_eq!(zero.to_string(), "0s");
        assert_eq!(zero.resolve(now()).0, now().as_millisecond());
        assert_eq!(zero.to_string().parse::<When>(), Ok(zero));

        let week = When::ago(Span::new().days(7)).unwrap();
        assert_eq!(week, "7d".parse::<When>().unwrap());
        assert_eq!(week.to_string(), "7d");
        assert_eq!(week.to_string().parse::<When>(), Ok(week));

        let one_hour = When::ago(Span::new().hours(1)).unwrap();
        let sixty_minutes = When::ago(Span::new().minutes(60)).unwrap();
        assert_ne!(one_hour, sixty_minutes);
    }

    #[test]
    fn at_round_trips_extreme_timestamps() {
        for ts in [Timestamp::MIN, Timestamp::UNIX_EPOCH, now(), Timestamp::MAX] {
            let when = When::at(ts);
            assert_eq!(when.resolve(now()).0, ts.as_millisecond());
            assert_eq!(when.to_string().parse::<When>(), Ok(when), "{ts}");
        }
        assert_ne!(When::at(Timestamp::MIN), When::at(Timestamp::MAX));
        assert_ne!(When::ago(Span::new()).unwrap(), When::at(now()));
    }

    proptest! {
        #[test]
        fn constructed_ago_round_trips_through_display_and_from_str(
            years in 0i64..=100,
            months in 0i64..=24,
            weeks in 0i64..=52,
            days in 0i64..=365,
            hours in 0i64..=48,
            minutes in 0i64..=120,
            seconds in 0i64..=120,
            milliseconds in 0i64..=1000,
            microseconds in 0i64..=1000,
            nanoseconds in 0i64..=1000,
        ) {
            let span = Span::new()
                .years(years)
                .months(months)
                .weeks(weeks)
                .days(days)
                .hours(hours)
                .minutes(minutes)
                .seconds(seconds)
                .milliseconds(milliseconds)
                .microseconds(microseconds)
                .nanoseconds(nanoseconds);
            let when = When::ago(span).expect("non-negative span");
            prop_assert_eq!(when.to_string().parse::<When>(), Ok(when));
        }

        #[test]
        fn constructed_at_round_trips_through_display_and_from_str(
            secs in Timestamp::MIN.as_second()..=Timestamp::MAX.as_second(),
            subsec_nanos in 0i32..1_000_000_000,
        ) {
            let ts = Timestamp::new(secs, subsec_nanos).expect("in range");
            let when = When::at(ts);
            prop_assert_eq!(when.to_string().parse::<When>(), Ok(when));
        }
    }
}
