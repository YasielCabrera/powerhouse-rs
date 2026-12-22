use anyhow::{Context, Result, ensure};
use chrono::{
    DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Timelike, Utc,
};
use serde::{Deserialize, Serialize};

pub type Instant = DateTime<Utc>;
pub fn parse(s: &str) -> Result<Instant> {
    let d = if let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        date.and_time(chrono::NaiveTime::MIN).and_utc()
    } else if let Ok(date) = s.parse::<NaiveDateTime>() {
        date.and_utc()
    } else {
        DateTime::parse_from_rfc3339(s)
            .context("expected a UTC date or ISO timestamp")?
            .with_timezone(&Utc)
    };
    ensure!((1..=9998).contains(&d.year()), "date out of range");
    DateTime::from_timestamp_millis(d.timestamp_millis()).context("timestamp out of range")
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
