use std::cell::RefCell;
use std::collections::BTreeMap;

use js_sys::{Array, Date, Function, Intl, Object, Reflect};
use wasm_bindgen::{JsCast, JsValue};

use crate::format::{TimezoneMode, format_utc_timestamp};

#[derive(Clone)]
pub struct LocalTimeFormatter {
    formatter: Option<Intl::DateTimeFormat>,
    named_cache: RefCell<BTreeMap<String, Option<Intl::DateTimeFormat>>>,
}

impl LocalTimeFormatter {
    const MAX_JS_DATE_MS: i64 = 8_640_000_000_000_000;
    const MIN_FOUR_DIGIT_YEAR_MS: i64 = -30_610_224_000_000;

    pub fn browser() -> Self {
        Self {
            formatter: Self::build_formatter(None),
            named_cache: RefCell::new(BTreeMap::new()),
        }
    }

    pub fn for_time_zone(time_zone: &str) -> Self {
        Self {
            formatter: Self::build_formatter(Some(time_zone)),
            named_cache: RefCell::new(BTreeMap::new()),
        }
    }

    pub fn supported_time_zones() -> Vec<String> {
        let Ok(intl) = Reflect::get(&js_sys::global(), &JsValue::from_str("Intl")) else {
            return Vec::new();
        };
        let Ok(func_val) = Reflect::get(&intl, &JsValue::from_str("supportedValuesOf")) else {
            return Vec::new();
        };
        let Ok(func) = func_val.dyn_into::<Function>() else {
            return Vec::new();
        };
        let Ok(result) = func.call1(&intl, &JsValue::from_str("timeZone")) else {
            return Vec::new();
        };
        let Ok(array) = result.dyn_into::<Array>() else {
            return Vec::new();
        };
        let mut zones = Vec::with_capacity(array.length() as usize);
        for item in array.iter() {
            if let Some(name) = item.as_string() {
                zones.push(name);
            }
        }
        zones
    }

    pub fn local_zone_name(&self) -> Option<String> {
        let formatter = self.formatter.as_ref()?;
        let opts = formatter.resolved_options();
        Reflect::get(&opts, &JsValue::from_str("timeZone"))
            .ok()
            .and_then(|v| v.as_string())
    }

    pub fn canonical_time_zone(&self, time_zone: &str) -> Option<String> {
        let fmt = self.cached_formatter(time_zone)?;
        let opts = fmt.resolved_options();
        Reflect::get(&opts, &JsValue::from_str("timeZone"))
            .ok()
            .and_then(|v| v.as_string())
            .filter(|s| !s.is_empty())
    }

    pub fn canonicalize_mode(&self, mode: TimezoneMode) -> Option<TimezoneMode> {
        match mode {
            TimezoneMode::Local => Some(TimezoneMode::Local),
            TimezoneMode::Utc => Some(TimezoneMode::Utc),
            TimezoneMode::Named(zone) => {
                let canon = self.canonical_time_zone(&zone)?;
                if canon.eq_ignore_ascii_case("UTC") || canon.eq_ignore_ascii_case("Etc/UTC") {
                    Some(TimezoneMode::Utc)
                } else {
                    Some(TimezoneMode::Named(canon))
                }
            }
        }
    }

    pub fn short_label(&self, mode: &TimezoneMode, now_ms: i64) -> String {
        match mode {
            TimezoneMode::Local => "Local".to_owned(),
            TimezoneMode::Utc => "UTC".to_owned(),
            TimezoneMode::Named(tz) => self
                .cached_formatter(tz)
                .and_then(|fmt| Self::extract_tz_name(&fmt, now_ms))
                .filter(|abbr| !abbr.is_empty())
                .unwrap_or_else(|| tz.clone()),
        }
    }

    fn cached_formatter(&self, time_zone: &str) -> Option<Intl::DateTimeFormat> {
        if let Some(found) = self.named_cache.borrow().get(time_zone) {
            return found.clone();
        }
        let built = Self::build_formatter(Some(time_zone));
        self.named_cache
            .borrow_mut()
            .insert(time_zone.to_owned(), built.clone());
        built
    }

    fn build_formatter(time_zone: Option<&str>) -> Option<Intl::DateTimeFormat> {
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
                return None;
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
            return None;
        }

        let intl = Reflect::get(&js_sys::global(), &JsValue::from_str("Intl")).ok()?;
        let ctor = Reflect::get(&intl, &JsValue::from_str("DateTimeFormat"))
            .ok()?
            .dyn_into::<Function>()
            .ok()?;
        let args = Array::of2(&locales, &options);
        Reflect::construct(&ctor, &args)
            .ok()?
            .dyn_into::<Intl::DateTimeFormat>()
            .ok()
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "JS Date milliseconds use f64; i64 timestamps within ECMA-262 Date bounds are exact"
    )]
    fn extract_tz_name(formatter: &Intl::DateTimeFormat, ts_ms: i64) -> Option<String> {
        if !(-Self::MAX_JS_DATE_MS..=Self::MAX_JS_DATE_MS).contains(&ts_ms) {
            return None;
        }
        let date = Date::new(&JsValue::from_f64(ts_ms as f64));
        if date.get_time().is_nan() {
            return None;
        }
        for part in formatter.format_to_parts(&date).iter() {
            let Ok(kind) = Reflect::get(&part, &JsValue::from_str("type")) else {
                continue;
            };
            if kind.as_string().as_deref() == Some("timeZoneName") {
                return Reflect::get(&part, &JsValue::from_str("value"))
                    .ok()
                    .and_then(|v| v.as_string());
            }
        }
        None
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "JS Date milliseconds use f64; i64 timestamps within ECMA-262 Date bounds are exact"
    )]
    fn format_with(formatter: Option<&Intl::DateTimeFormat>, ts_ms: i64) -> String {
        if !(-Self::MAX_JS_DATE_MS..=Self::MAX_JS_DATE_MS).contains(&ts_ms)
            || ts_ms < Self::MIN_FOUR_DIGIT_YEAR_MS
        {
            return format_utc_timestamp(ts_ms);
        }
        let Some(formatter) = formatter else {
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

    pub fn format_local(&self, ts_ms: i64) -> String {
        Self::format_with(self.formatter.as_ref(), ts_ms)
    }

    pub fn format(&self, mode: &TimezoneMode, ts_ms: i64) -> String {
        mode.format(ts_ms, |tz, ms| match tz {
            None => self.format_local(ms),
            Some(zone) => match self.cached_formatter(zone) {
                Some(fmt) => Self::format_with(Some(&fmt), ms),
                None => self.format_local(ms),
            },
        })
    }
}
