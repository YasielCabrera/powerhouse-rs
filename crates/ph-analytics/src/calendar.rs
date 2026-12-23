use anyhow::{Context, Result, ensure};
use chrono::{
    DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Timelike, Utc,
    Weekday,
};
use ph_sdk::Fault;
use serde::{Deserialize, Serialize};

pub type Instant = DateTime<Utc>;
/// The start of a date, or a time. It takes the ISO forms that Luxon takes in
/// TypeScript, such as `2024-02`, `20240201`, `2024-W05`, `2024-032` and
/// `2024-02-01T00:00`. Without an offset they are in UTC.
///
/// TypeScript also takes a time without a date, which means today, and the name
/// of a time zone. It ignores a text that is not a date.
pub fn parse(s: &str) -> Result<Instant> {
    let time = short(s)
        .or_else(|| {
            let date = NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?;
            Some(date.and_time(chrono::NaiveTime::MIN).and_utc())
        })
        .or_else(|| s.parse::<NaiveDateTime>().ok().map(|time| time.and_utc()))
        .or_else(|| Some(DateTime::parse_from_rfc3339(s).ok()?.with_timezone(&Utc)))
        .with_context(|| {
            Fault::BAD_USER_INPUT.because(format!("{s:?} is not an ISO date or time"))
        })?;
    ensure!((1..=9998).contains(&time.year()), "date out of range");
    DateTime::from_timestamp_millis(time.timestamp_millis()).context("timestamp out of range")
}
/// Exactly this many digits from the start of the text.
fn digits(text: &mut &str, count: usize) -> Option<u32> {
    let (number, rest) = text.split_at_checked(count)?;
    if !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    *text = rest;
    number.parse().ok()
}
/// The next part of a date or time, with or without its separator.
fn part(text: &mut &str, separator: char) -> Option<u32> {
    *text = text.strip_prefix(separator).unwrap_or(text);
    digits(text, 2)
}
fn short(s: &str) -> Option<Instant> {
    let (date, time) = match s.split_once(['T', 't']) {
        Some((date, time)) => (short_date(date)?, short_time(time)?),
        None => (short_date(s)?, Duration::zero()),
    };
    let midnight = date.and_time(chrono::NaiveTime::MIN).and_utc();
    midnight.checked_add_signed(time)
}
fn short_date(mut text: &str) -> Option<NaiveDate> {
    let year = digits(&mut text, 4)? as i32;
    let rest = text.strip_prefix('-').unwrap_or(text);
    if let Some(mut week) = rest.strip_prefix('W') {
        let number = digits(&mut week, 2)?;
        let day = match week.strip_prefix('-').unwrap_or(week) {
            "" if week.is_empty() => 1,
            mut day => digits(&mut day, 1).filter(|_| day.is_empty())?,
        };
        let day = Weekday::try_from(u8::try_from(day.checked_sub(1)?).ok()?).ok()?;
        return NaiveDate::from_isoywd_opt(year, number, day);
    }
    if rest.len() == 3 {
        let mut day = rest;
        return NaiveDate::from_yo_opt(year, digits(&mut day, 3)?);
    }
    let (mut month, mut day) = (1, 1);
    if !text.is_empty() {
        month = part(&mut text, '-')?;
    }
    if !text.is_empty() {
        day = part(&mut text, '-')?;
    }
    NaiveDate::from_ymd_opt(year, month, day).filter(|_| text.is_empty())
}
/// The time since midnight in UTC.
fn short_time(text: &str) -> Option<Duration> {
    let (mut time, zone) = text.split_at(text.find(['Z', 'z', '+', '-']).unwrap_or(text.len()));
    let hours = digits(&mut time, 2)?;
    let (mut minutes, mut seconds, mut millis) = (0, 0, 0);
    if !time.is_empty() {
        minutes = part(&mut time, ':')?;
    }
    if !time.is_empty() {
        seconds = part(&mut time, ':')?;
        if let Some(fraction) = time.strip_prefix(['.', ',']) {
            if fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            millis = format!("{fraction:0<3}")[..3].parse().ok()?;
            time = "";
        }
    }
    let midnight = hours == 24 && (minutes, seconds, millis) == (0, 0, 0);
    if !time.is_empty() || !(hours < 24 || midnight) || minutes > 59 || seconds > 59 {
        return None;
    }
    let time = Duration::seconds(i64::from(hours * 3600 + minutes * 60 + seconds));
    let offset = match zone {
        "" | "Z" | "z" => 0,
        _ => {
            let mut rest = &zone[1..];
            let hours = digits(&mut rest, 2)?;
            let minutes = if rest.is_empty() {
                0
            } else {
                part(&mut rest, ':')?
            };
            if !rest.is_empty() {
                return None;
            }
            let size = i64::from(hours * 60 + minutes);
            if zone.starts_with('-') { -size } else { size }
        }
    };
    Some(time + Duration::milliseconds(millis) - Duration::minutes(offset))
}
pub(crate) fn iso(t: Instant) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

#[derive(Default, Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Granularity {
    Hourly,
    Daily,
    Weekly,
    Monthly,
    Quarterly,
    SemiAnnual,
    Annual,
    #[default]
    Total,
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Calendar {
    /// The installed TypeScript engine rounds the last month, year and hour
    /// to a calendar boundary. Preserve its behavior on the public graph.
    #[default]
    Powerhouse,
    /// Clip every terminal interval to the caller's exact end.
    Clipped,
}
pub(crate) struct Bucket {
    pub label: String,
    pub start: Instant,
    pub end: Instant,
}
impl Granularity {
    fn label(self, dt: Instant) -> String {
        let year = dt.year();
        let m = dt.month0();
        match self {
            Self::Hourly => dt.format("%Y/%m/%d/%H").to_string(),
            Self::Daily => dt.format("%Y/%m/%d").to_string(),
            Self::Weekly => format!("{}/W{}", dt.iso_week().year(), dt.iso_week().week()),
            Self::Monthly => dt.format("%Y/%m").to_string(),
            Self::Quarterly => format!("{year}/Q{}", m / 3 + 1),
            Self::SemiAnnual => format!("{year}/H{}", m / 6 + 1),
            Self::Annual => year.to_string(),
            Self::Total => "total".to_owned(),
        }
    }
    pub(crate) fn periods(
        self,
        mut t: Instant,
        end: Instant,
        calendar: Calendar,
    ) -> Result<Vec<Bucket>> {
        let mut periods = vec![];
        let compat = calendar == Calendar::Powerhouse;
        while t < end {
            ensure!(
                periods.len() < 50_000,
                "analytics range exceeds 50000 periods"
            );
            let midnight = t.date_naive().and_time(chrono::NaiveTime::MIN).and_utc();
            let next_month = |month0: u32| {
                Utc.with_ymd_and_hms(t.year() + (month0 / 12) as i32, month0 % 12 + 1, 1, 0, 0, 0)
                    .single()
                    .context("invalid calendar boundary")
            };
            let next = match self {
                Self::Total => end,
                Self::Hourly => midnight + Duration::hours(i64::from(t.hour() + 1)),
                Self::Daily => midnight + Duration::days(1),
                Self::Weekly => {
                    midnight + Duration::days(i64::from(7 - t.weekday().num_days_from_monday()))
                }
                Self::Monthly => next_month(t.month())?,
                // The reference uses strict month < 3, < 6 and < 9.
                Self::Quarterly if compat => next_month((3 * (t.month() / 3 + 1)).min(12))?,
                Self::Quarterly => next_month(3 * (t.month0() / 3 + 1))?,
                Self::SemiAnnual => next_month(6 * (t.month0() / 6 + 1))?,
                Self::Annual => next_month(12)?,
            };
            let boundary = match self {
                Self::Annual | Self::Monthly | Self::Hourly if compat => next,
                Self::Daily if compat && next.date_naive() == end.date_naive() => end,
                _ => next.min(end),
            };
            ensure!(boundary > t, "invalid analytics calendar");
            periods.push(Bucket {
                label: self.label(t),
                start: t,
                end: boundary,
            });
            t = boundary;
        }
        Ok(periods)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_forms() {
        for (text, time) in [
            ("2024", "2024-01-01T00:00:00.000Z"),
            ("2024-02", "2024-02-01T00:00:00.000Z"),
            ("202402", "2024-02-01T00:00:00.000Z"),
            ("20240203", "2024-02-03T00:00:00.000Z"),
            ("2024-0203", "2024-02-03T00:00:00.000Z"),
            ("2024-W05", "2024-01-29T00:00:00.000Z"),
            ("2024W053", "2024-01-31T00:00:00.000Z"),
            ("2020-W53-7", "2021-01-03T00:00:00.000Z"),
            ("2024-060", "2024-02-29T00:00:00.000Z"),
            ("2024-02-01T07", "2024-02-01T07:00:00.000Z"),
            ("2024-02-01T07:30", "2024-02-01T07:30:00.000Z"),
            ("20240201T073015,1239", "2024-02-01T07:30:15.123Z"),
            ("2024-02T07:30+02", "2024-02-01T05:30:00.000Z"),
            ("2024-02-01T00:00:00.5-0030", "2024-02-01T00:30:00.500Z"),
            ("2024-02-29T24:00", "2024-03-01T00:00:00.000Z"),
            // Forms of earlier versions that Luxon does not take.
            ("2024-02-01 07:30:15Z", "2024-02-01T07:30:15.000Z"),
            ("2024-2-1", "2024-02-01T00:00:00.000Z"),
        ] {
            assert_eq!(iso(parse(text).unwrap()), time, "{text}");
        }
        for text in [
            "",
            "yesterday",
            "2024-",
            "2024-2",
            "2024-13",
            "2023-02-29",
            "2024-02-01T",
            "2024-W54",
            "2024-W05-8",
            "2024-W05-",
            "2024-000",
            "2024-02-01T7",
            "2024-02-01T24:01",
            "2024-02-01T07:60",
            "2024-02-01T07:30:15.",
            "2024-02-01T07:30+2",
            "12:00",
            "2024-02-01x",
            "2024-é",
            "0000",
            "9999",
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
        let error = parse("yesterday").unwrap_err();
        assert!(Fault::BAD_USER_INPUT.caused(&error), "{error}");
    }
}
