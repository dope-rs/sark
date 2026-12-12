use crate::{field::date::{Omit, Stamp}, h1::codec::numbers};

pub trait Sealed {}

impl Sealed for Omit {}
impl Sealed for Stamp {}

const DAYS: [[u8; 3]; 7] = [
    *b"Thu", *b"Fri", *b"Sat", *b"Sun", *b"Mon", *b"Tue", *b"Wed",
];
const MONTHS: [[u8; 3]; 12] = [
    *b"Mar", *b"Apr", *b"May", *b"Jun", *b"Jul", *b"Aug", *b"Sep", *b"Oct", *b"Nov", *b"Dec",
    *b"Jan", *b"Feb",
];

/// Formats a civil day with the time of day from the same Unix timestamp.
pub(super) const fn stamp(day: u64, seconds: u64) -> Option<Stamp> {
    const YEAR_10000: u64 = 2_932_897;
    if day >= YEAR_10000 {
        return None;
    }
    let day = day as u32;
    let shifted = day + 719_468;
    let era = shifted / 146_097;
    let era_day = shifted % 146_097;
    let era_year = (era_day - era_day / 1_460 + era_day / 36_524 - era_day / 146_096) / 365;
    let year_day = era_day - (365 * era_year + era_year / 4 - era_year / 100);
    let month = (5 * year_day + 2) / 153;
    let date = year_day - (153 * month + 2) / 5 + 1;
    let year = era_year + era * 400 + (month >= 10) as u32;
    let daytime = (seconds % 86_400) as usize;
    let mut bytes = *b"Thu, 01 Jan 1970 00:00:00 GMT";
    let out = bytes.as_mut_ptr();
    // SAFETY: the admitted years 1970..=9999 fit the calendar arithmetic.
    // Its March-based month is 0..12, and each pair is below 100.
    // All fixed writes end within the exclusive 29-byte stamp.
    unsafe {
        out.cast::<[u8; 3]>().write(DAYS[(day % 7) as usize]);
        numbers::raw::pair(out.add(5), date as usize);
        out.add(8)
            .cast::<[u8; 3]>()
            .write(*MONTHS.as_ptr().add(month as usize));
        numbers::raw::pair(out.add(12), (year / 100) as usize);
        numbers::raw::pair(out.add(14), (year % 100) as usize);
        numbers::raw::pair(out.add(17), daytime / 3_600);
        numbers::raw::pair(out.add(20), daytime % 3_600 / 60);
        numbers::raw::pair(out.add(23), daytime % 60);
    }
    Some(Stamp(bytes))
}
