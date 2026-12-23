//! `Date.parse` as Node has it. Authors of workflows write dates in many forms,
//! so this reads all that a TypeScript server reads: the ISO forms, and then
//! the freer forms of the V8 parser. A date and time without an offset is a
//! local time of the server. A date alone in the ISO form is midnight in UTC.
use chrono::{DateTime, Local, LocalResult, NaiveDateTime, Offset, TimeDelta, TimeZone};

/// Milliseconds since 1970, or `None` where JavaScript has `NaN`.
pub(crate) fn parse(text: &str) -> Option<i64> {
    parse_in(text, &Local)
}
/// The last moment that a JavaScript date can have.
const MAX_MS: i64 = 8_640_000_000_000_000;

fn parse_in(text: &str, zone: &impl TimeZone) -> Option<i64> {
    let (day, time, offset) = Parser::new(text).parse()?;
    let ms = day.checked_mul(86_400_000)?.checked_add(time)?;
    let ms = match offset {
        Some(seconds) => ms - seconds * 1000,
        None => to_utc(ms, zone)?,
    };
    (ms.abs() <= MAX_MS).then_some(ms)
}
/// A time that a change of the clock skips or repeats has the offset from
/// before the change, as in ECMAScript.
fn to_utc(local_ms: i64, zone: &impl TimeZone) -> Option<i64> {
    let local = DateTime::from_timestamp_millis(local_ms)?.naive_utc();
    let offset = |time: &NaiveDateTime| match zone.offset_from_local_datetime(time) {
        LocalResult::Single(offset) | LocalResult::Ambiguous(offset, _) => Some(offset),
        LocalResult::None => None,
    };
    // Samoa skipped a whole day.
    let known =
        (0..=48).find_map(|n| offset(&local.checked_sub_signed(TimeDelta::minutes(30 * n))?))?;
    Some(local_ms - i64::from(known.fix().local_minus_utc()) * 1000)
}
/// Days since 1970 in the Gregorian calendar.
fn days(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year.rem_euclid(400);
    let of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

#[derive(Clone, Copy, PartialEq)]
enum Token {
    /// The value of at most nine digits, and how many digits there were.
    Number(i64, usize),
    Symbol(char),
    Month(i64),
    /// The hours that it adds.
    HalfDay(i64),
    /// The offset in hours, and the length of the name.
    Zone(i64, usize),
    /// The `T` of the ISO form.
    Separator,
    Word,
    Space,
    Other,
    End,
}
const MONTHS: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
fn word(text: &str) -> Token {
    let length = text.chars().count();
    let lower = text.to_ascii_lowercase();
    let month = MONTHS.iter().position(|name| lower.starts_with(name));
    if let Some(month) = month {
        return Token::Month(month as i64 + 1);
    }
    let zone = |hours| Token::Zone(hours, length);
    match lower.as_str() {
        "am" => Token::HalfDay(0),
        "pm" => Token::HalfDay(12),
        "ut" | "utc" | "z" | "gmt" => zone(0),
        "cdt" | "est" => zone(-5),
        "cst" | "mdt" => zone(-6),
        "edt" => zone(-4),
        "mst" | "pdt" => zone(-7),
        "pst" => zone(-8),
        "t" => Token::Separator,
        _ => Token::Word,
    }
}
fn is_space(c: char) -> bool {
    crate::ecma::is_space(c)
}

struct Parser<'a> {
    rest: &'a str,
    next: Token,
    date: Vec<i64>,
    month: Option<i64>,
    iso: bool,
    time: Vec<i64>,
    half_day: Option<i64>,
    sign: Option<i64>,
    hour: Option<i64>,
    minute: Option<i64>,
}
impl<'a> Parser<'a> {
    fn new(text: &'a str) -> Self {
        let mut parser = Self {
            rest: text,
            next: Token::End,
            date: vec![],
            month: None,
            iso: false,
            time: vec![],
            half_day: None,
            sign: None,
            hour: None,
            minute: None,
        };
        parser.take();
        parser
    }
    fn split(&mut self, end: usize) -> &'a str {
        let (head, tail) = self.rest.split_at(end);
        self.rest = tail;
        head
    }
    fn while_(&mut self, accepts: impl Fn(char) -> bool) -> &'a str {
        let end = self.rest.find(|c| !accepts(c));
        self.split(end.unwrap_or(self.rest.len()))
    }
    fn parentheses(&mut self) {
        let mut open = 0;
        let end = self.rest.char_indices().find_map(|(at, c)| {
            match c {
                '(' => open += 1,
                ')' => open -= 1,
                _ => {}
            }
            (open <= 0).then_some(at + c.len_utf8())
        });
        self.split(end.unwrap_or(self.rest.len()));
    }
    fn read(&mut self) -> Token {
        let Some(first) = self.rest.chars().next() else {
            return Token::End;
        };
        match first {
            '0'..='9' => {
                let digits = self.while_(|c| c.is_ascii_digit());
                let significant = digits.trim_start_matches('0');
                let kept = &significant[..significant.len().min(9)];
                Token::Number(kept.parse().unwrap_or(0), digits.len())
            }
            ':' | '-' | '+' | '.' | ')' => {
                self.split(1);
                Token::Symbol(first)
            }
            c if is_space(c) => {
                self.split(c.len_utf8());
                Token::Space
            }
            c if c >= 'A' => word(self.while_(|c| c >= 'A' && !is_space(c))),
            '(' => {
                self.parentheses();
                Token::Other
            }
            c => {
                self.split(c.len_utf8());
                Token::Other
            }
        }
    }
    fn take(&mut self) -> Token {
        let next = self.read();
        std::mem::replace(&mut self.next, next)
    }
    fn skip(&mut self, symbol: char) -> bool {
        let found = self.next == Token::Symbol(symbol);
        if found {
            self.take();
        }
        found
    }
    /// The next number, if it has this many digits and is in the range.
    fn fixed(&mut self, digits: usize, range: std::ops::RangeInclusive<i64>) -> Option<i64> {
        match self.next {
            Token::Number(n, length) if length == digits && range.contains(&n) => {
                self.take();
                Some(n)
            }
            _ => None,
        }
    }
    fn expects(&self, n: i64) -> bool {
        match self.time.len() {
            1 | 2 => n < 60,
            3 => n < 1000,
            _ => false,
        }
    }
    /// The ISO form. Gives the first token that does not belong to it, which
    /// is the end for a complete one. `None` for a text that is no date.
    fn iso(&mut self) -> Option<Token> {
        if let Token::Symbol(sign @ ('+' | '-')) = self.next {
            let token = self.take();
            let Some(year) = self.fixed(6, 0..=999_999) else {
                return Some(token);
            };
            if sign == '-' && year == 0 {
                return Some(token);
            }
            self.date.push(if sign == '-' { -year } else { year });
        } else if let Some(year) = self.fixed(4, 0..=9999) {
            self.date.push(year);
        } else {
            return Some(self.take());
        }
        for last in [12, 31] {
            if !self.skip('-') {
                break;
            }
            let Some(part) = self.fixed(2, 1..=last) else {
                return Some(self.take());
            };
            self.date.push(part);
        }
        if self.next == Token::Separator {
            self.take();
            self.iso_time()?;
        } else if self.next != Token::End {
            return Some(self.take());
        } else {
            self.zone(0);
        }
        self.iso = true;
        Some(Token::End)
    }
    fn iso_time(&mut self) -> Option<()> {
        let hour = self.fixed(2, 0..=24)?;
        let last = if hour == 24 { 0 } else { 59 };
        self.time.push(hour);
        self.skip(':').then_some(())?;
        let minute = self.fixed(2, 0..=last)?;
        self.time.push(minute);
        if self.skip(':') {
            let second = self.fixed(2, 0..=last)?;
            self.time.push(second);
            if self.skip('.') {
                let Token::Number(n, digits) = self.take() else {
                    return None;
                };
                (hour != 24 || n == 0).then_some(())?;
                self.time.push(milliseconds(n, digits));
            }
        }
        match self.next {
            Token::Zone(_, 1) => {
                self.take();
                self.zone(0);
            }
            Token::Symbol(sign @ ('+' | '-')) => {
                self.take();
                self.sign = Some(if sign == '-' { -1 } else { 1 });
                let (hour, minute) = if let Token::Number(n, 4) = self.next {
                    self.take();
                    (n / 100, n % 100)
                } else {
                    let hour = self.fixed(2, 0..=23)?;
                    self.skip(':').then_some(())?;
                    (hour, self.fixed(2, 0..=59)?)
                };
                (hour < 24 && minute < 60).then_some(())?;
                (self.hour, self.minute) = (Some(hour), Some(minute));
            }
            _ => {}
        }
        (self.next == Token::End).then_some(())
    }
    fn zone(&mut self, hours: i64) {
        self.sign = Some(if hours < 0 { -1 } else { 1 });
        (self.hour, self.minute) = (Some(hours.abs()), Some(0));
    }
    /// The day, the milliseconds in it, and the offset in seconds.
    fn parse(mut self) -> Option<(i64, i64, Option<i64>)> {
        let mut token = self.iso()?;
        let mut numbers = !self.date.is_empty();
        while token != Token::End {
            match token {
                Token::Number(n, _) => {
                    numbers = true;
                    self.number(n)?;
                }
                Token::HalfDay(hours) if !self.time.is_empty() => self.half_day = Some(hours),
                Token::Month(month) => {
                    self.month = Some(month);
                    self.skip('-');
                }
                Token::Zone(hours, _) if numbers => self.zone(hours),
                Token::HalfDay(_) | Token::Zone(..) | Token::Separator | Token::Word => {
                    // Words are allowed before the first number, apart from it.
                    if numbers || matches!(self.next, Token::Number(..)) {
                        return None;
                    }
                }
                Token::Symbol(sign @ ('+' | '-'))
                    if (self.hour, self.minute) == (Some(0), Some(0)) || !self.time.is_empty() =>
                {
                    numbers = true;
                    self.offset(sign)?;
                }
                Token::Symbol('+' | '-' | ')') if numbers => return None,
                _ => {}
            }
            token = self.take();
        }
        self.finish()
    }
    fn number(&mut self, n: i64) -> Option<()> {
        if self.skip(':') {
            if self.skip(':') {
                self.time.is_empty().then_some(())?;
                self.time.extend([n, 0]);
            } else {
                (self.time.len() < 4).then(|| self.time.push(n))?;
                self.skip('.');
            }
            return Some(());
        }
        let point = self.skip('.');
        if point && self.expects(n) {
            self.time.push(n);
            let Token::Number(fraction, digits) = self.take() else {
                return None;
            };
            self.time.push(milliseconds(fraction, digits));
            self.time.resize(4, 0);
        } else if self.hour.is_some() && self.minute.is_none() && n < 60 {
            self.minute = Some(n);
        } else if self.expects(n) {
            self.time.push(n);
            self.time.resize(4, 0);
            let ends = matches!(
                self.next,
                Token::End | Token::Space | Token::Zone(_, 1) | Token::Symbol('+' | '-')
            );
            ends.then_some(())?;
        } else {
            (self.date.len() < 3).then(|| self.date.push(n))?;
            self.skip('-');
        }
        Some(())
    }
    /// An offset after a time or after `UTC`.
    fn offset(&mut self, sign: char) -> Option<()> {
        self.sign = Some(if sign == '-' { -1 } else { 1 });
        let (mut n, mut digits) = (0, 0);
        if let Token::Number(number, length) = self.next {
            self.take();
            (n, digits) = (number, length);
        }
        (self.hour, self.minute) = match digits {
            _ if self.next == Token::Symbol(':') => (Some(n), None),
            1 | 2 => (Some(n), Some(0)),
            3 | 4 => (Some(n / 100), Some(n % 100)),
            _ => return None,
        };
        Some(())
    }
    fn finish(mut self) -> Option<(i64, i64, Option<i64>)> {
        let is_day = |n: i64| (1..=31).contains(&n);
        if self.date.is_empty() {
            return None;
        }
        self.date.resize(3, 1);
        let [a, b, c] = self.date[..] else {
            return None;
        };
        let (mut year, month, day) = match self.month {
            None if self.iso || !is_day(a) => (a, b, c),
            None => (c, a, b),
            Some(month) if !is_day(a) => (a, month, b),
            Some(month) => (b, month, a),
        };
        if !self.iso {
            year += match year {
                0..=49 => 2000,
                50..=99 => 1900,
                _ => 0,
            };
        }
        ((1..=12).contains(&month) && is_day(day)).then_some(())?;
        self.time.resize(4, 0);
        let [mut hour, minute, second, ms] = self.time[..] else {
            return None;
        };
        if let Some(offset) = self.half_day {
            (hour <= 12).then_some(())?;
            hour = hour % 12 + offset;
        }
        let midnight = hour == 24 && minute == 0 && second == 0 && ms == 0;
        ((hour < 24 && minute < 60 && second < 60 && ms < 1000) || midnight).then_some(())?;
        let time = ((hour * 60 + minute) * 60 + second) * 1000 + ms;
        let mut offset = None;
        if let Some(sign) = self.sign {
            let (hour, minute) = (self.hour.unwrap_or(0), self.minute.unwrap_or(0));
            // V8 counts in 32 bits and refuses what does not fit in a signed number.
            let seconds = i32::try_from((hour * 3600 + minute * 60) as u32).ok()?;
            offset = Some(sign * i64::from(seconds));
        }
        Some((days(year, month, day), time, offset))
    }
}
/// The first three digits of a fraction.
fn milliseconds(n: i64, digits: usize) -> i64 {
    match digits {
        1 => n * 100,
        2 => n * 10,
        _ => n / 10_i64.pow(digits.min(9) as u32 - 3),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    /// `interop/workflow-rules.mjs` records what Node reads in each time zone.
    #[test]
    fn a_text_is_the_same_date_as_in_node() {
        let record = include_str!("../../../interop/workflow-rules.json");
        let record: Value = serde_json::from_str(record).unwrap();
        let zones = record["dates"].as_object().unwrap();
        for (name, cases) in zones {
            let zone: chrono_tz::Tz = name.parse().unwrap();
            for case in cases.as_array().unwrap() {
                let text = case[0].as_str().unwrap();
                assert_eq!(
                    parse_in(text, &zone),
                    case[1].as_i64(),
                    "{text:?} in {name}"
                );
            }
        }
        assert!(zones.len() > 2);
    }
}
