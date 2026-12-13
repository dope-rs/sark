use std::time::Duration;

#[derive(Debug)]
pub enum Error {
    Length { actual: usize },
    Digit { index: usize, byte: u8 },
    Unit { byte: u8 },
    Duplicate,
}

const SECONDS: u8 = 1;
const NANOS: u8 = 2;

/// The length admission bounds every decimal prefix to at most eight digits.
pub(in crate::protocol) fn parse(input: &[u8], out: &mut [u8; 9]) -> Result<(), Error> {
    let (digits, unit) = match input {
        [digits @ .., unit] if (1..=8).contains(&digits.len()) => (digits, *unit),
        _ => {
            return Err(Error::Length {
                actual: input.len(),
            });
        }
    };
    let mut value = 0u64;
    for (index, &byte) in digits.iter().enumerate() {
        let digit = match byte {
            b'0'..=b'9' => u64::from(byte - b'0'),
            _ => return Err(Error::Digit { index, byte }),
        };
        value = value * 10 + digit;
    }
    let (scale, count) = match unit {
        b'H' => (SECONDS, value * 3_600),
        b'M' => (SECONDS, value * 60),
        b'S' => (SECONDS, value),
        b'm' => (NANOS, value * 1_000_000),
        b'u' => (NANOS, value * 1_000),
        b'n' => (NANOS, value),
        byte => return Err(Error::Unit { byte }),
    };
    let [word @ .., tag] = out;
    *word = count.to_ne_bytes();
    *tag = scale;
    Ok(())
}

pub(in crate::protocol) fn duration(bytes: &[u8; 9]) -> Option<Duration> {
    let [word @ .., tag] = bytes;
    match *tag {
        0 => None,
        SECONDS => Some(Duration::from_secs(u64::from_ne_bytes(*word))),
        NANOS.. => Some(Duration::from_nanos(u64::from_ne_bytes(*word))),
    }
}
