use crate::{json, request};
use o3::{
    data,
    proof::{Primal as _, decimal, width},
};

pub(super) struct Numeral {
    pub(super) len: usize,
    is_minus: bool,
    count: usize,
    mass: u64,
    power: i32,
}

const TENS: [f64; 23] = {
    let mut tens = [1.0; 23];
    let mut at = 1;
    while at < tens.len() {
        tens[at] = tens[at - 1] * 10.0;
        at += 1;
    }
    tens
};

impl Numeral {
    #[inline(never)]
    pub(super) fn find(text: &[u8], at: usize) -> Result<(Self, usize), json::Error> {
        let rest = text.get(at..).unwrap_or_default();
        use crate::json::read::look::end;
        let stop = match Self::read(rest) {
            Ok(number) => {
                use crate::json::read::look::ends;
                let stop = at + number.len;
                if text.get(stop).copied().is_none_or(ends) {
                    return Ok((number, stop));
                }
                stop
            }
            Err(bad) => at + bad,
        };
        Err(json::Error::new(end(text, stop, request::Invalid::Number)))
    }

    #[inline(never)]
    pub(super) fn float(text: &[u8], at: usize) -> Result<(f64, usize), json::Error> {
        let (number, end) = Self::find(text, at)?;
        match number.real(&text[at..]) {
            Some(value) => Ok((value, end)),
            None => Err(json::Error::new((end, request::Invalid::Range))),
        }
    }

    #[inline(always)]
    pub(super) fn read(text: &[u8]) -> Result<Self, usize> {
        let (is_minus, digits) = match text {
            [b'-', digits @ ..] => (true, digits),
            _ => (false, text),
        };
        let (mut mass, mut rest) = decimal::Figures::read(0, digits);
        let mut count = digits.len() - rest.len();
        if count == 0 || count > 1 && matches!(digits, [b'0', ..]) {
            return Err(text.len() - digits.len() + count.min(1));
        }
        let mut power = 0;
        if let [b'.', digits @ ..] = rest {
            (mass, rest) = decimal::Figures::read(mass, digits);
            let places = digits.len() - rest.len();
            if places == 0 {
                return Err(text.len() - rest.len());
            }
            count += places;
            power = -(places as i32);
        }
        if let [b'e' | b'E', tail @ ..] = rest {
            let (size, scale) = Self::scale(tail);
            rest = &tail[size..];
            let Some(scale) = scale else {
                return Err(text.len() - rest.len());
            };
            power += scale;
        }
        Ok(Self {
            len: text.len() - rest.len(),
            is_minus,
            count,
            mass,
            power,
        })
    }

    #[inline(never)]
    fn scale(text: &[u8]) -> (usize, Option<i32>) {
        const FAR: i32 = 1 << 20;
        let (is_minus, digits) = match text {
            [b'-', digits @ ..] => (true, digits),
            [b'+', digits @ ..] | digits => (false, digits),
        };
        let (scale, rest) = decimal::Figures::read(0, digits);
        let scale = match digits.len() - rest.len() {
            0 => None,
            1..=4 => Some(scale as i32),
            _ => Some(FAR),
        };
        let scale = scale.map(|scale| if is_minus { -scale } else { scale });
        (text.len() - rest.len(), scale)
    }

    #[inline(always)]
    pub(super) fn real(&self, text: &[u8]) -> Option<f64> {
        let ten = TENS.get(self.power.unsigned_abs() as usize);
        if let Some(ten) = ten
            && self.count < 20
            && self.mass <= 1 << 53
        {
            let mass = self.mass as i64 as f64;
            let real = if self.power < 0 {
                mass / ten
            } else {
                mass * ten
            };
            return Some(if self.is_minus { -real } else { real });
        }
        Self::far(&text[..self.len])
    }

    #[inline(never)]
    fn far(text: &[u8]) -> Option<f64> {
        use std::str::from_utf8;
        let real: f64 = from_utf8(text).ok()?.parse().ok()?;
        real.is_finite().then_some(real)
    }
}

#[inline(never)]
pub(super) fn wide<T: width::Bitwidth>(text: &[u8], at: usize) -> Result<(T, usize), json::Error> {
    use crate::json::read::look::solid;
    use o3::proof::decimal::{Minimal, Minus, Parsing, Prelude};
    let at = solid(text, at);
    let rest = text.get(at..).unwrap_or_default();
    if let Some((value, rest)) = Parsing::<T, Minus, Minimal, Prelude>::lead(rest) {
        return Ok((value, text.len() - rest.len()));
    }
    let mut number = Parsing::<T, Minus, Minimal, Prelude>::BLANK;
    let left = number.read(rest).map_err(|bad| {
        use o3::proof::decimal::Loss;
        let cause = match bad {
            Loss::Surfeit(..) | Loss::Signage(b'-') => request::Invalid::Range,
            _ => request::Invalid::Number,
        };
        json::Error::new((at + number.split().0.get(), cause))
    })?;
    let value = number.finish().map_err(|bad| {
        use o3::proof::decimal::Absence;
        let cause = match bad {
            Absence::Vanish(..) => request::Invalid::Range,
            _ if rest.is_empty() => request::Invalid::End,
            _ => request::Invalid::Number,
        };
        json::Error::new((at, cause))
    })?;
    Ok((value, text.len() - left.len()))
}

#[inline(never)]
pub(super) fn scaled<T: width::Bitwidth, const N: usize>(
    text: &[u8],
) -> Option<data::Decimal<T, N>> {
    use o3::proof::decimal::Liberal;
    match data::Decimal::lead::<Liberal>(text) {
        Some((value, [])) => Some(value),
        _ => None,
    }
}
