use super::ColumnKind;
use chrono::{Duration, NaiveDate, NaiveDateTime, NaiveTime};
use model::core::value::Value;

/// What a key number counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyScale {
    Int,
    Micros,
    Days,
}

impl KeyScale {
    pub fn of(kind: ColumnKind) -> Option<Self> {
        match kind {
            ColumnKind::Int => Some(Self::Int),
            ColumnKind::Timestamp | ColumnKind::TimestampTz => Some(Self::Micros),
            ColumnKind::Date => Some(Self::Days),
            _ => None,
        }
    }

    /// The smallest and largest numbers a key of this scale can have.
    fn limits(self) -> (i64, i64) {
        match self {
            Self::Int => (i64::MIN, i64::MAX),
            Self::Micros => {
                let first = first_day().and_time(NaiveTime::MIN);
                let last = last_day()
                    .and_hms_micro_opt(23, 59, 59, 999_999)
                    .unwrap_or_else(|| last_day().and_time(NaiveTime::MIN));
                (
                    (first - epoch()).num_microseconds().unwrap_or(i64::MIN),
                    (last - epoch()).num_microseconds().unwrap_or(i64::MAX),
                )
            }
            Self::Days => (
                (first_day() - epoch_day()).num_days(),
                (last_day() - epoch_day()).num_days(),
            ),
        }
    }
}

/// Years 1 to 9999: every engine compares dates in that range, and block
/// mode refuses keys outside it.
fn first_day() -> NaiveDate {
    NaiveDate::from_ymd_opt(1, 1, 1).unwrap_or(NaiveDate::MIN)
}

fn last_day() -> NaiveDate {
    NaiveDate::from_ymd_opt(9999, 12, 31).unwrap_or(NaiveDate::MAX)
}

fn epoch_day() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).unwrap_or_default()
}

fn epoch() -> NaiveDateTime {
    epoch_day().and_time(NaiveTime::MIN)
}

/// The number of a key value the probe read.
pub fn number_of(kind: ColumnKind, value: &Value) -> Result<Option<i64>, String> {
    if matches!(value, Value::Null) {
        return Ok(None);
    }

    let Some(scale) = KeyScale::of(kind) else {
        return Err(format!("{value:?}, which block mode can't segment"));
    };

    let n = match (scale, value) {
        (KeyScale::Int, Value::Int(i)) => *i,
        (KeyScale::Int, Value::UInt(u)) => {
            i64::try_from(*u).map_err(|_| format!("{u}, outside the signed 64-bit range"))?
        }
        // UTC, as the normal text: a value with an offset is moved to UTC,
        // one without is taken as UTC.
        (
            KeyScale::Micros,
            Value::Timestamp {
                value: ts,
                offset_secs,
            },
        ) => {
            let utc = match offset_secs.filter(|&s| s != 0) {
                Some(s) => ts
                    .checked_sub_signed(Duration::seconds(i64::from(s)))
                    .ok_or_else(|| format!("{ts}, outside years 1 to 9999"))?,
                None => *ts,
            };
            (utc - epoch())
                .num_microseconds()
                .ok_or_else(|| format!("{value:?}, outside years 1 to 9999"))?
        }
        (KeyScale::Days, Value::Date(d)) => (*d - epoch_day()).num_days(),
        (_, other) => return Err(format!("{other:?}, which block mode can't segment")),
    };

    let (lo, hi) = scale.limits();
    if !(lo..=hi).contains(&n) {
        return Err(format!("{value:?}, outside years 1 to 9999"));
    }
    Ok(Some(n))
}

/// The key value a database compares with for number `n`, clamped to the
/// scale's limits (an open-ended range reaches past them; no key does).
pub fn bound_of(kind: ColumnKind, n: i64) -> Value {
    let Some(scale) = KeyScale::of(kind) else {
        return Value::Int(n);
    };
    let (lo, hi) = scale.limits();
    let n = n.clamp(lo, hi);
    match scale {
        KeyScale::Int => Value::Int(n),
        KeyScale::Micros => Value::Timestamp {
            value: epoch() + Duration::microseconds(n),
            offset_secs: (kind == ColumnKind::TimestampTz).then_some(0),
        },
        KeyScale::Days => Value::Date(epoch_day() + Duration::days(n)),
    }
}
