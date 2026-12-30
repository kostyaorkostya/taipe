use js_sys::{Array, Date, Function, Intl, Object, Reflect};
use wasm_bindgen::{JsCast, JsValue};

use crate::format::{TimezoneMode, format_utc_timestamp};

/// Browser `Intl.DateTimeFormat`-backed local timestamp formatter using host
/// timezone rules for DST accuracy without bundling `jiff-tzdb`.
#[derive(Clone)]
pub struct LocalTimeFormatter {
    formatter: Option<Intl::DateTimeFormat>,
}

impl LocalTimeFormatter {
    const MAX_JS_DATE_MS: i64 = 8_640_000_000_000_000;
    const MIN_FOUR_DIGIT_YEAR_MS: i64 = -30_610_224_000_000;

    pub fn browser() -> Self {
        Self::build(None)
    }

    pub fn for_time_zone(time_zone: &str) -> Self {
        Self::build(Some(time_zone))
    }

    fn build(time_zone: Option<&str>) -> Self {
        let locales = Array::new();
        locales.push(&JsValue::from_str("en-US"));

        let options = Object::new();
        let pairs = [
            ("year", "numeric"),
            ("month", "2-digit"),
            ("day", "2-digit"),
            ("hour", "2-digit"),
            ("minute", "2-digit"),
            ("second", "2-digit"),
            ("hourCycle", "h23"),
            ("timeZoneName", "short"),
        ];
        for (key, val) in pairs {
            if Reflect::set(&options, &JsValue::from_str(key), &JsValue::from_str(val)).is_err() {
                return Self { formatter: None };
            }
        }
        if let Some(tz) = time_zone
            && Reflect::set(
                &options,
                &JsValue::from_str("timeZone"),
                &JsValue::from_str(tz),
            )
            .is_err()
        {
            return Self { formatter: None };
        }

        let intl = Reflect::get(&js_sys::global(), &JsValue::from_str("Intl")).ok();
        let ctor = intl
            .and_then(|v| Reflect::get(&v, &JsValue::from_str("DateTimeFormat")).ok())
            .and_then(|v| v.dyn_into::<Function>().ok());
        let Some(ctor) = ctor else {
            return Self { formatter: None };
        };
        let args = Array::of2(&locales, &options);
        let formatter = Reflect::construct(&ctor, &args)
            .ok()
            .and_then(|v| v.dyn_into::<Intl::DateTimeFormat>().ok());
        Self { formatter }
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "JS Date milliseconds use f64; i64 timestamps within ECMA-262 Date bounds are exact"
    )]
    pub fn format_local(&self, ts_ms: i64) -> String {
        if !(-Self::MAX_JS_DATE_MS..=Self::MAX_JS_DATE_MS).contains(&ts_ms)
            || ts_ms < Self::MIN_FOUR_DIGIT_YEAR_MS
        {
            return format_utc_timestamp(ts_ms);
        }
        let Some(formatter) = &self.formatter else {
            return format_utc_timestamp(ts_ms);
        };
        let date = Date::new(&JsValue::from_f64(ts_ms as f64));
        if date.get_time().is_nan() {
            return format_utc_timestamp(ts_ms);
        }
        let parts = formatter.format_to_parts(&date);
        let mut year = String::new();
        let mut month = String::new();
        let mut day = String::new();
        let mut hour = String::new();
        let mut minute = String::new();
        let mut second = String::new();
        let mut tz_name = String::new();

        for part in parts.iter() {
            let Ok(kind) = Reflect::get(&part, &JsValue::from_str("type")) else {
                continue;
            };
            let Ok(val) = Reflect::get(&part, &JsValue::from_str("value")) else {
                continue;
            };
            let (Some(kind), Some(val)) = (kind.as_string(), val.as_string()) else {
                continue;
            };
            match kind.as_str() {
                "year" => year = val,
                "month" => month = val,
                "day" => day = val,
                "hour" => hour = if val == "24" { "00".to_owned() } else { val },
                "minute" => minute = val,
                "second" => second = val,
                "timeZoneName" => tz_name = val,
                _ => {}
            }
        }

        if year.len() != 4
            || !year.bytes().all(|b| b.is_ascii_digit())
            || month.is_empty()
            || day.is_empty()
            || hour.is_empty()
        {
            return format_utc_timestamp(ts_ms);
        }
        if tz_name.is_empty() {
            format!("{year}-{month}-{day} {hour}:{minute}:{second}")
        } else {
            format!("{year}-{month}-{day} {hour}:{minute}:{second} {tz_name}")
        }
    }

    pub fn format(&self, mode: TimezoneMode, ts_ms: i64) -> String {
        mode.format(ts_ms, |ms| self.format_local(ms))
    }
}
