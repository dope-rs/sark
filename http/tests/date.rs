pub mod common;

use std::fmt::Write as _;

use common::wire::date::{CASES, MAX_SECONDS, MONTHS, WEEKDAYS};
use sark_http::{field::date::Stamp, o3::base::time};

#[test]
fn known_imf_fixdates() {
    let epoch = const { Stamp::from_unix(time::Unix::ZERO) };
    assert_eq!(epoch.map(|stamp| *stamp.as_bytes()), Some(*CASES[0].1));
    for (seconds, expected) in CASES {
        let stamp = Stamp::from_unix(time::Unix::new(seconds)).expect("supported civil year");
        assert_eq!(stamp.as_bytes(), expected);
    }
}

#[test]
fn every_day_matches_ref() {
    let mut expected = String::with_capacity(29);
    let last_day = MAX_SECONDS / 86_400;
    let mut elapsed: u64 = 0;
    for year in 1970..=1970 + last_day / 365 {
        let leap =
            year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
        for (month, days) in MONTHS {
            for day in 1..=days + u8::from(month == "Feb" && leap) {
                if elapsed > last_day {
                    return;
                }
                let midnight = elapsed * 86_400;
                let weekday = WEEKDAYS[(elapsed % 7) as usize];
                for sample in [0, 43_210, 86_399] {
                    let offset = sample.min(MAX_SECONDS - midnight);
                    let stamp =
                        Stamp::from_unix(time::Unix::new(midnight + offset)).expect("clock range");
                    expected.clear();
                    write!(
                        expected,
                        "{weekday}, {day:02} {month} {year:04} {:02}:{:02}:{:02} GMT",
                        offset / 3_600,
                        offset / 60 % 60,
                        offset % 60
                    )
                    .expect("string formatting");
                    assert_eq!(stamp.as_bytes().as_slice(), expected.as_bytes());
                }
                elapsed += 1;
            }
        }
    }
}

#[test]
fn rejects_unsupported_year() {
    for seconds in [253_402_300_800, u64::MAX] {
        assert!(Stamp::from_unix(time::Unix::new(seconds)).is_none());
    }
}
