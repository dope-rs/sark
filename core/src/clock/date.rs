use crate::reply;
use o3::data;

const WEEK: [&[u8]; 7] = [
    b"Thursday",
    b"Friday",
    b"Saturday",
    b"Sunday",
    b"Monday",
    b"Tuesday",
    b"Wednesday",
];
const MONTH: [&[u8; 3]; 12] = [
    b"Jan", b"Feb", b"Mar", b"Apr", b"May", b"Jun", b"Jul", b"Aug", b"Sep", b"Oct", b"Nov", b"Dec",
];
const DAY: u64 = 86_400;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Date([u8; 29]);

impl Date {
    pub fn new(second: u64) -> Self {
        let days = second / DAY;
        let (year, month, day) = split(days);
        let mut text = *b"Thu, 01 Jan 1970 00:00:00 GMT";
        text[..3].copy_from_slice(&WEEK[(days % 7) as usize][..3]);
        text[5..7].copy_from_slice(&pair(day));
        text[8..11].copy_from_slice(MONTH[month as usize - 1]);
        text[12..14].copy_from_slice(&pair(year / 100));
        text[14..16].copy_from_slice(&pair(year));
        text[17..19].copy_from_slice(&pair(second / 3600 % 24));
        text[20..22].copy_from_slice(&pair(second / 60 % 60));
        text[23..25].copy_from_slice(&pair(second % 60));
        Self(text)
    }

    pub const fn as_bytes(&self) -> &[u8; 29] {
        &self.0
    }

    pub fn parse(text: &[u8], now: u64) -> Option<u64> {
        let (week, day, month, year, time) = match text {
            [_, _, _, b',', b' ', rest @ ..] => {
                let [_, _, b' ', _, _, _, b' ', _, _, _, _, b' ', tail @ ..] = rest else {
                    return None;
                };
                let time = tail.strip_suffix(b" GMT")?;
                (
                    &text[..3],
                    number(&text[5..7])?,
                    &text[8..11],
                    number(&text[12..16])?,
                    time,
                )
            }
            [_, _, _, b' ', _, _, _, b' ', _, _, b' ', rest @ ..] => {
                let (time, [b' ', year @ ..]) = rest.split_last_chunk::<5>()? else {
                    return None;
                };
                let day = &text[8..10];
                (
                    &text[..3],
                    number(day.strip_prefix(b" ").unwrap_or(day))?,
                    &text[4..7],
                    number(year)?,
                    time,
                )
            }
            _ => {
                let (name, rest) = text.strip_suffix(b" GMT")?.split_last_chunk::<20>()?;
                let [b',', b' ', _, _, b'-', _, _, _, b'-', _, _, b' ', time @ ..] = rest else {
                    return None;
                };
                if !(6..=9).contains(&name.len()) {
                    return None;
                }
                let limit = split(now / DAY).0 + 50;
                let short = number(&rest[9..11])?;
                let year = (limit - short) / 100 * 100 + short;
                (
                    name,
                    number(&rest[2..4])?,
                    &rest[5..8],
                    year,
                    time.as_slice(),
                )
            }
        };
        let [_, _, b':', _, _, b':', _, _] = time else {
            return None;
        };
        let hour = number(&time[..2])?;
        let minute = number(&time[3..5])?;
        let second = number(&time[6..])?;
        if hour > 23 || minute > 59 || second > 60 || second == 60 && (hour, minute) != (23, 59) {
            return None;
        }
        let month = MONTH.iter().position(|name| *name == month)? as u8 + 1;
        if !(1970..=9999).contains(&year) {
            return None;
        }
        let data::Date(days) = data::Date::new(year as i32, month, u8::try_from(day).ok()?)?;
        let days = days as u64;
        let name = WEEK[(days % 7) as usize];
        if week != name && week != &name[..3] {
            return None;
        }
        Some(days * DAY + hour * 3600 + minute * 60 + second)
    }
}

fn split(days: u64) -> (u64, u8, u64) {
    let (year, month, day) = data::Date(days as i32).split();
    (year as u64, month.get().get(), day.get().get().into())
}

fn pair(n: u64) -> [u8; 2] {
    use o3::proof::decimal::Printer;
    Printer::<u8>::PAIRS[(n % 100) as usize]
}

fn number(bytes: &[u8]) -> Option<u64> {
    use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
    Parsing::<u64, Signless, Liberal, Entire>::parse(bytes).ok()
}

impl reply::Value for Date {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run(self.as_bytes());
    }
}
