use crate::{
    json::{
        self,
        read::{look, numeral},
    },
    request,
};
use o3::{data, proof::width};
use std::borrow;

/// reads one value after the other out of a text; `parse` reads a whole one
#[derive(Clone)]
pub struct Reader<'a> {
    pub(in crate::json) place: json::read::place::Place<'a>,
}

impl<'a> Reader<'a> {
    #[inline]
    pub fn parse<T: crate::Decode<'a, M>, M>(text: &'a [u8]) -> Result<T, json::Error> {
        let mut from = Self {
            place: json::read::place::Place::new(text),
        };
        let mut value = T::decode(&mut from);
        if value.is_err() || from.place.at != text.len() {
            settle(text, from.place.at, &mut value);
        }
        value
    }

    #[inline(always)]
    pub fn read<T: crate::Decode<'a, M>, M>(&mut self) -> Result<T, json::Error> {
        if T::INLINE {
            return T::decode(self);
        }
        let mut from = self.clone();
        let value = T::decode(&mut from);
        *self = from;
        value
    }

    /// a value that may be missing but is never `null`
    #[inline(always)]
    pub fn some<T: crate::Decode<'a, M>, M>(&mut self) -> Result<Option<T>, json::Error> {
        self.read().map(Some)
    }

    #[inline]
    pub const fn fail(&self, cause: request::Invalid) -> json::Error {
        json::Error::new((self.place.at, cause))
    }

    pub fn peek(&mut self) -> Option<u8> {
        self.place.blanks();
        self.place.text().get(self.place.at).copied()
    }

    #[inline]
    pub fn object(&mut self) -> Result<json::Object<'_, 'a>, json::Error> {
        self.place.open(b'{')?;
        Ok(json::Object {
            value: self,
            is_open: true,
            last: None,
            is_first: true,
        })
    }

    #[inline]
    pub fn list(&mut self) -> Result<json::List<'_, 'a>, json::Error> {
        self.place.open(b'[')?;
        Ok(json::List {
            from: self,
            is_open: true,
            is_first: true,
        })
    }

    #[inline(always)]
    pub fn string(&mut self) -> Result<borrow::Cow<'a, str>, json::Error> {
        if !self.place.is_at(b'"') {
            return self.place.lost(request::Invalid::Type);
        }
        let from = self.place.at + 1;
        let Some(text) = self.place.ahead.cut(from) else {
            return self.place.lost(request::Invalid::Type);
        };
        let end = from + text.len();
        if look::byte(self.place.text(), end) == b'"' {
            self.place.at = end + 1;
            return Ok(borrow::Cow::Borrowed(text));
        }
        use crate::json::read::string::string;
        let mut ahead = self.place.ahead;
        let read = string(&mut ahead, from, text);
        self.place.ahead = ahead;
        let (text, at) = match read {
            Ok(pair) => pair,
            Err(bad) => return Err(json::Error::new(bad)),
        };
        self.place.at = at;
        Ok(text)
    }

    pub fn validate(&mut self) -> Result<(), json::Error> {
        use crate::json::read::look::pass;
        if !self.place.is_at(b'"') {
            return self.place.lost(request::Invalid::Type);
        }
        self.place.at = pass(&mut self.place.ahead, self.place.at, 0).map_err(json::Error::new)?;
        Ok(())
    }

    #[inline(always)]
    pub fn number<T: width::Bitwidth>(&mut self) -> Result<T, json::Error> {
        let mut letters = look::letters(self.place.text(), self.place.at);
        if letters[0] == b' ' {
            self.place.at += 1;
            letters = look::letters(self.place.text(), self.place.at);
        }
        use crate::json::read::{look::short, numeral::wide};
        if let Some((value, count)) = short(letters) {
            self.place.at += count;
            return Ok(value);
        }
        let (value, at) = wide(self.place.text(), self.place.at)?;
        self.place.at = at;
        Ok(value)
    }

    pub(in crate::json) fn digits(&mut self) -> Result<&'a str, json::Error> {
        use std::str::from_utf8;
        self.place.blanks();
        let start = self.place.at;
        let (_, end) = numeral::Numeral::find(self.place.text(), start)?;
        self.place.at = end;
        from_utf8(&self.place.text()[start..end]).map_err(|_utf8| self.fail(request::Invalid::Utf8))
    }

    #[inline(always)]
    pub fn float(&mut self) -> Result<f64, json::Error> {
        self.place.blanks();
        let (value, at) = numeral::Numeral::float(self.place.text(), self.place.at)?;
        self.place.at = at;
        Ok(value)
    }

    #[inline(always)]
    pub fn decimal<T: width::Bitwidth, const N: usize>(
        &mut self,
    ) -> Result<data::Decimal<T, N>, json::Error> {
        use o3::proof::decimal::Minimal;
        if self.place.is_at(b'"') {
            let from = self.place.at + 1;
            let text = self.place.ahead.cut(from).unwrap_or_default();
            let end = from + text.len();
            if look::byte(self.place.text(), end) == b'"'
                && let Some(value) = numeral::scaled(text.as_bytes())
            {
                self.place.at = end + 1;
                return Ok(value);
            }
        } else if let Some((value, rest)) = data::Decimal::lead::<Minimal>(self.place.rest())
            && rest.first().is_none_or(|byte| look::ends(*byte))
        {
            self.place.at = self.place.text().len() - rest.len();
            return Ok(value);
        }
        let mut apart = self.clone();
        let value = coded(&mut apart);
        *self = apart;
        value
    }

    #[inline(always)]
    pub fn boolean(&mut self) -> Result<bool, json::Error> {
        use crate::json::read::look::flag;
        if let Some((value, at)) = flag(self.place.text(), self.place.at) {
            self.place.at = at;
            return Ok(value);
        }
        self.place.blanks();
        let Some((value, at)) = flag(self.place.text(), self.place.at) else {
            return self.place.lost(request::Invalid::Type);
        };
        self.place.at = at;
        Ok(value)
    }

    /// the last member of a record
    #[inline(always)]
    pub fn last<T: crate::Decode<'a, M>, M>(&mut self) -> Result<T, json::Error> {
        if T::INLINE {
            return T::last(self);
        }
        self.read()
    }

    /// is it a `null`, which is behind us then
    #[inline(always)]
    pub fn is_null(&mut self) -> bool {
        self.place.blanks();
        let end = self.place.at + 4;
        use crate::json::read::look::is_here;
        let is_null = is_here(self.place.text(), self.place.at, "null")
            && self.place.text().get(end).copied().is_none_or(look::ends);
        if is_null {
            self.place.at = end;
        }
        is_null
    }

    pub fn skip(&mut self) -> Result<(), json::Error> {
        self.place.pass()
    }

    /// the value in front as it is written, judged like every other
    pub fn part(&mut self) -> Result<&'a str, json::Error> {
        use o3::data::bytes::text::Str;
        self.place.blanks();
        let start = self.place.at;
        self.place.pass()?;
        Str::new(&self.place.text()[start..self.place.at])
            .map(Str::text)
            .map_err(|bad| json::Error::new((start + bad.valid_up_to(), request::Invalid::Utf8)))
    }
}

#[inline(never)]
fn settle<T>(text: &[u8], at: usize, value: &mut Result<T, json::Error>) {
    let error = match value {
        Ok(_) => {
            use crate::json::read::look::{blanks, odd};
            let at = blanks(text, at);
            if at == text.len() {
                return;
            }
            json::Error::new(odd(text, at))
        }
        Err(error) => *error,
    };
    let mut place = json::read::place::Place::new(text);
    let read = place.pass().and_then(|()| place.end());
    *value = Err(match (read, error.cause.is_broken()) {
        (Ok(()), true) => json::Error {
            cause: request::Invalid::Type,
            ..error
        },
        (Err(broken), false) => broken,
        _ => error,
    });
}

#[cold]
#[inline(never)]
fn coded<T: width::Bitwidth, const N: usize>(
    from: &mut Reader<'_>,
) -> Result<data::Decimal<T, N>, json::Error> {
    if from.peek() != Some(b'"') {
        let place = &mut from.place;
        let (_, end) = numeral::Numeral::find(place.text(), place.at)?;
        place.at = end;
        return Err(from.fail(request::Invalid::Range));
    }
    let text = from.string()?;
    if let Some(value) = numeral::scaled(text.as_bytes()) {
        return Ok(value);
    }
    let number = numeral::Numeral::read(text.as_bytes());
    Err(from.fail(match number {
        Ok(number) if number.len == text.len() => request::Invalid::Range,
        _ => request::Invalid::Type,
    }))
}
