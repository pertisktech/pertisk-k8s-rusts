//! CronJob schedules: the standard 5-field cron syntax and `@` macros that
//! upstream's robfig/cron parser accepts, evaluated in UTC.

#[derive(Debug, PartialEq)]
pub struct Schedule {
    minutes: u64,
    hours: u64,
    days: u64,
    months: u64,
    weekdays: u64,
    any_day: bool,
    any_weekday: bool,
}

const MONTHS: &[&str] = &["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
const WEEKDAYS: &[&str] = &["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

/// Lookback bound for [`Schedule::latest`]: one leap year of minutes.
const MAX_LOOKBACK_MINUTES: u64 = 366 * 24 * 60;

impl Schedule {
    pub fn parse(spec: &str) -> Option<Self> {
        let mut spec = spec.trim();
        if let Some(rest) = spec.strip_prefix("CRON_TZ=").or_else(|| spec.strip_prefix("TZ=")) {
            spec = rest.split_once(char::is_whitespace)?.1.trim();
        }
        let spec = match spec {
            "@yearly" | "@annually" => "0 0 1 1 *",
            "@monthly" => "0 0 1 * *",
            "@weekly" => "0 0 * * 0",
            "@daily" | "@midnight" => "0 0 * * *",
            "@hourly" => "0 * * * *",
            other => other,
        };
        let fields: Vec<&str> = spec.split_whitespace().collect();
        let [minute, hour, day, month, weekday] = fields[..] else {
            return None;
        };
        let (days, any_day) = field(day, 1, 31, &[], 0)?;
        let (weekdays, any_weekday) = field(weekday, 0, 7, WEEKDAYS, 0)?;
        Some(Self {
            minutes: field(minute, 0, 59, &[], 0)?.0,
            hours: field(hour, 0, 23, &[], 0)?.0,
            days,
            months: field(month, 1, 12, MONTHS, 1)?.0,
            weekdays: (weekdays | (weekdays >> 7)) & 0x7f,
            any_day,
            any_weekday,
        })
    }

    /// Whether the schedule fires in the minute containing `unix_secs`.
    pub fn fires_at(&self, unix_secs: u64) -> bool {
        let days = unix_secs / 86_400;
        let secs = unix_secs % 86_400;
        let (_, month, day) = civil_from_days(days as i64);
        let weekday = (days + 4) % 7;
        let bit = |mask: u64, n: u64| mask & (1 << n) != 0;
        let day_ok = bit(self.days, day);
        let weekday_ok = bit(self.weekdays, weekday);
        let date_ok = if self.any_day || self.any_weekday {
            day_ok && weekday_ok
        } else {
            day_ok || weekday_ok
        };
        bit(self.minutes, secs % 3600 / 60) && bit(self.hours, secs / 3600) && bit(self.months, month) && date_ok
    }

    /// The most recent scheduled minute (unix secs) in `(after, now]`.
    pub fn latest(&self, now: u64, after: u64) -> Option<u64> {
        let newest = now / 60;
        let oldest = (after / 60 + 1).max(newest.saturating_sub(MAX_LOOKBACK_MINUTES));
        (oldest..=newest).rev().map(|minute| minute * 60).find(|&t| self.fires_at(t))
    }
}

/// Parse one cron field into a bitmask; the flag is robfig's "star bit"
/// (field starts with `*` or `?`), which switches day matching to AND.
fn field(text: &str, min: u64, max: u64, names: &[&str], name_base: u64) -> Option<(u64, bool)> {
    let mut mask = 0u64;
    for part in text.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((range, step)) => (range, step.parse::<u64>().ok().filter(|s| *s > 0)?),
            None => (part, 1),
        };
        let value = |v: &str| -> Option<u64> {
            let n = v.parse::<u64>().ok().or_else(|| {
                let lower = v.to_ascii_lowercase();
                names.iter().position(|name| *name == lower).map(|i| i as u64 + name_base)
            })?;
            (min..=max).contains(&n).then_some(n)
        };
        let (start, end) = match range {
            "*" | "?" => (min, max),
            _ => match range.split_once('-') {
                Some((a, b)) => (value(a)?, value(b)?),
                None if part.contains('/') => (value(range)?, max),
                None => {
                    let n = value(range)?;
                    (n, n)
                }
            },
        };
        if start > end {
            return None;
        }
        for n in (start..=end).step_by(step as usize) {
            mask |= 1 << n;
        }
    }
    Some((mask, text.starts_with('*') || text.starts_with('?')))
}

/// Days since the Unix epoch → (year, month 1–12, day 1–31).
fn civil_from_days(days: i64) -> (i64, u64, u64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u64;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u64;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(y: i64, mo: u64, d: u64, h: u64, mi: u64) -> u64 {
        let mut days = 0i64;
        while civil_from_days(days) != (y, mo, d) {
            days += 1;
        }
        days as u64 * 86_400 + h * 3600 + mi * 60
    }

    #[test]
    fn civil_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_819), (2027, 1, 1));
    }

    #[test]
    fn hourly_at_a_fixed_minute() {
        let s = Schedule::parse("34 * * * *").unwrap();
        let t = at(2026, 12, 21, 4, 34);
        assert!(s.fires_at(t));
        assert!(s.fires_at(t + 59));
        assert!(!s.fires_at(t + 60));
        assert_eq!(s.latest(t + 30 * 60, 0), Some(t));
        assert_eq!(s.latest(t + 30 * 60, t), None);
        assert_eq!(s.latest(t + 61 * 60, t), Some(t + 3600));
    }

    #[test]
    fn steps_ranges_lists_and_names() {
        let s = Schedule::parse("*/15 9-17 * jan,JUL mon-fri").unwrap();
        assert!(s.fires_at(at(2027, 1, 4, 9, 45)));
        assert!(!s.fires_at(at(2027, 1, 4, 9, 50)));
        assert!(!s.fires_at(at(2027, 1, 3, 9, 45)));
        assert!(!s.fires_at(at(2027, 2, 1, 9, 45)));
        assert_eq!(Schedule::parse("5/20 * * * *").unwrap().minutes, (1 << 5) | (1 << 25) | (1 << 45));
        assert_eq!(Schedule::parse("0 0 * * 7").unwrap().weekdays, 1);
    }

    #[test]
    fn day_of_month_or_day_of_week_when_both_restricted() {
        let s = Schedule::parse("0 0 1 * mon").unwrap();
        assert!(s.fires_at(at(2027, 1, 1, 0, 0)));
        assert!(s.fires_at(at(2027, 1, 4, 0, 0)));
        assert!(!s.fires_at(at(2027, 1, 5, 0, 0)));
        let s = Schedule::parse("0 0 1 * *").unwrap();
        assert!(!s.fires_at(at(2027, 1, 4, 0, 0)));
    }

    #[test]
    fn macros_and_time_zone_prefix() {
        assert_eq!(Schedule::parse("@hourly"), Schedule::parse("0 * * * *"));
        assert_eq!(Schedule::parse("CRON_TZ=UTC 0 3 * * *"), Schedule::parse("0 3 * * *"));
        assert!(Schedule::parse("61 * * * *").is_none());
        assert!(Schedule::parse("* * * *").is_none());
        assert!(Schedule::parse("*/0 * * * *").is_none());
    }
}
