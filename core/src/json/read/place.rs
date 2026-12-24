use crate::{
    json::{
        self,
        read::{look, string},
    },
    request,
};

/// where a reader stands in its text, and how much deeper it may go
#[derive(Clone)]
pub(in crate::json) struct Place<'a> {
    pub(super) ahead: string::Ahead<'a>,
    pub(in crate::json) at: usize,
    pub(in crate::json) room: usize,
    /// how much memory its lists and maps may still take
    pub(in crate::json) left: usize,
}

impl<'a> Place<'a> {
    #[inline]
    pub(super) fn new(text: &'a [u8]) -> Self {
        use o3::data::bytes::json::DEPTH;
        Self {
            ahead: string::Ahead::new(text),
            at: 0,
            room: DEPTH,
            left: usize::MAX,
        }
    }

    /// memory for a value that is kept with others of its kind
    pub(in crate::json) fn pay(&mut self, size: usize) -> Result<(), json::Error> {
        let none = json::Error::new((self.at, request::Invalid::Room));
        self.left = self.left.checked_sub(size).ok_or(none)?;
        Ok(())
    }

    /// the letters of a number
    pub(in crate::json) fn digits(&mut self) -> Result<&'a str, json::Error> {
        use crate::json::read::numeral::Numeral;
        use std::str::from_utf8;
        self.blanks();
        let start = self.at;
        let (_, end) = Numeral::find(self.text(), start)?;
        self.at = end;
        let broken = json::Error::new((end, request::Invalid::Utf8));
        from_utf8(&self.text()[start..end]).map_err(|_utf8| broken)
    }

    #[inline]
    pub(in crate::json) const fn text(&self) -> &'a [u8] {
        self.ahead.as_bytes()
    }

    #[inline]
    pub(in crate::json) fn rest(&self) -> &'a [u8] {
        self.text().get(self.at..).unwrap_or_default()
    }

    #[inline(always)]
    pub(in crate::json) fn blanks(&mut self) {
        use crate::json::read::look::solid;
        self.at = solid(self.text(), self.at);
    }

    #[inline(always)]
    pub(in crate::json) fn either(&mut self) -> Option<bool> {
        use crate::json::read::look::either;
        let (value, at) = either(self.text(), self.at)?;
        self.at = at;
        Some(value)
    }

    #[inline(always)]
    pub(in crate::json) fn is_at(&mut self, byte: u8) -> bool {
        if look::byte(self.text(), self.at) == byte {
            return true;
        }
        self.blanks();
        look::byte(self.text(), self.at) == byte
    }

    #[inline(always)]
    pub(in crate::json) fn step(&mut self, byte: u8) -> Result<(), json::Error> {
        if self.is_at(byte) {
            self.at += 1;
            return Ok(());
        }
        Err(strays(self.text(), self.at, byte))
    }

    #[inline]
    pub(in crate::json) fn open(&mut self, byte: u8) -> Result<(), json::Error> {
        if !self.is_at(byte) {
            return self.lost(request::Invalid::Type);
        }
        self.at += 1;
        let Some(room) = self.room.checked_sub(1) else {
            return Err(json::Error::new((self.at, request::Invalid::Depth)));
        };
        self.room = room;
        Ok(())
    }

    #[inline(always)]
    pub(super) fn more(
        &mut self,
        is_open: &mut bool,
        is_first: &mut bool,
        end: u8,
    ) -> Result<bool, json::Error> {
        if !*is_open {
            return Ok(false);
        }
        self.blanks();
        match self.text().get(self.at) {
            Some(byte) if *byte == end => {
                self.at += 1;
                self.room += 1;
                *is_open = false;
                return Ok(false);
            }
            Some(_) if *is_first => *is_first = false,
            Some(b',') => self.at += 1,
            _ => return Err(json::Error::new(look::odd(self.text(), self.at))),
        }
        Ok(true)
    }

    #[inline]
    pub(super) fn lost<T>(&self, cause: request::Invalid) -> Result<T, json::Error> {
        use crate::json::read::look::end;
        Err(json::Error::new(end(self.text(), self.at, cause)))
    }

    pub(super) fn end(&mut self) -> Result<(), json::Error> {
        self.blanks();
        if self.at == self.text().len() {
            Ok(())
        } else {
            Err(json::Error::new((self.at, request::Invalid::Byte)))
        }
    }

    pub(super) fn pass(&mut self) -> Result<(), json::Error> {
        use crate::json::read::look::pass;
        self.at = pass(&mut self.ahead, self.at, self.room).map_err(json::Error::new)?;
        Ok(())
    }
}

#[cold]
fn strays(text: &[u8], at: usize, want: u8) -> json::Error {
    json::Error::new(match (want, look::byte(text, at)) {
        (b',', b']') => (at + 1, request::Invalid::Type),
        (b']', b',') => (at + 1, request::Invalid::Long),
        _ => look::odd(text, at),
    })
}
