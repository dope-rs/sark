use crate::{
    head,
    request::{self, Source as _},
};
use o3::{
    data::bytes::scan,
    proof::{outcome, width},
};

/// what a pair is made of
const PAIR: u128 = !(1 << b'&');
const NAME: u128 = PAIR & !(1 << b'=');
const PLAIN: u128 = request::Code::FORM;

/// the pairs that nobody has read
#[derive(Clone, Copy, Debug)]
pub struct Entries<'a>(&'a [u8]);

impl<'a> Entries<'a> {
    pub const fn new(query: &'a [u8]) -> Self {
        Self(query)
    }

    /// each name is asked once, in the order of the kind; what does not stand so is found by its name
    #[inline(always)]
    pub fn fill<F: head::Fields<'a>>(mut self) -> F::Slots {
        let mut slots = F::Slots::default();
        if const { F::QUERY.is_plain() } {
            F::pairs(&mut slots, &mut self);
        }
        if !self.0.is_empty() && !F::is_full(&slots) {
            slots = self.rest::<F>(slots);
        }
        slots
    }

    /// another order, another name, another spelling: pair by pair until each name has its value
    #[cold]
    #[inline(never)]
    pub(crate) fn rest<F: head::Fields<'a>>(mut self, mut slots: F::Slots) -> F::Slots {
        while !self.0.is_empty() && !F::is_full(&slots) {
            let front = self;
            let name = self.name();
            let is_near = match name {
                request::Text::Plain(name) => {
                    const { F::QUERY.sizes() }.unbounded_shr(name.len() as u32) & 1 != 0
                }
                request::Text::Coded(..) => true,
            };
            if !is_near {
                self.pass();
                continue;
            }
            if const { F::QUERY.is_plain() } {
                let mut walk = front;
                F::pairs(&mut slots, &mut walk);
                if walk.0.len() < front.0.len() {
                    self = walk;
                    continue;
                }
            }
            match name.string() {
                Ok(name) => self.give::<F>(&name, &mut slots),
                Err(_) => self.pass(),
            }
        }
        slots
    }

    /// the value goes to all who ask for this name, or nobody does
    fn give<F: head::Fields<'a>>(&mut self, name: &str, slots: &mut F::Slots) {
        let value = *self;
        let mut at = 0;
        while let Some(found) = F::QUERY.find(request::Text::Plain(name), at) {
            *self = value;
            F::answer(slots, found, self);
            at = found + 1;
        }
        if at == 0 {
            self.pass();
        }
    }

    /// over what is left of a pair
    fn pass(&mut self) {
        let (_, rest) = scan::Class::<PAIR, false>::cut(self.0);
        self.0 = behind(rest);
    }

    /// the name in front, and on to its value
    fn name(&mut self) -> request::Text<'a> {
        let text = self.0;
        let (plain, rest) = scan::Ascii::<{ PLAIN & NAME }>::cut(text);
        if matches!(rest, [] | [b'=' | b'&', ..]) {
            self.0 = rest.strip_prefix(b"=").unwrap_or(rest);
            return request::Text::Plain(plain.as_str());
        }
        let (_, rest) = scan::Class::<NAME, false>::cut(rest);
        self.0 = rest.strip_prefix(b"=").unwrap_or(rest);
        let (name, _) = text.split_at(text.len() - rest.len());
        request::Text::new(name, request::Code::Form)
    }

    /// a value by its letters, and what stands behind it
    #[cold]
    #[inline(never)]
    fn letters<T: request::Param<'a, M>, M>(mut self) -> (head::Slot<T>, Self) {
        let read = match self.value() {
            Some(text) => text.parse().into(),
            None => head::Slot::Free,
        };
        (read, self)
    }
}

impl<'a> request::Source<'a> for Entries<'a> {
    #[inline(always)]
    fn open(&mut self, name: &[u8]) -> Result<(), outcome::Dry> {
        self.0 = self.0.strip_prefix(name).ok_or(outcome::Dry)?;
        Ok(())
    }

    #[inline(always)]
    fn number<T>(&mut self) -> Option<T>
    where
        T: width::Bitwidth,
        T::Naked: TryFrom<i64>,
    {
        use o3::proof::decimal::{Liberal, Minus, Parsing, Prelude};
        let (number, rest) = Parsing::<T, Minus, Liberal, Prelude>::lead(self.0)?;
        self.0 = next(rest)?;
        Some(number)
    }

    #[inline(always)]
    fn flag(&mut self) -> Option<bool> {
        let (is, tail) = match self.0.strip_prefix(b"true") {
            Some(tail) => (true, tail),
            None => (false, self.0.strip_prefix(b"false")?),
        };
        self.0 = next(tail)?;
        Some(is)
    }

    #[inline(always)]
    fn late<T: request::Param<'a, M>, M>(&mut self) -> head::Slot<T> {
        let read;
        (read, *self) = self.letters();
        read
    }

    #[inline(always)]
    fn field(&mut self) -> Option<(&'a str, &'a [u8])> {
        let text = self.0;
        let (word, tail) = scan::Ascii::<{ PLAIN & PAIR }>::cut(text);
        let word = word.as_str();
        if let Some(rest) = next(tail) {
            self.0 = rest;
            return Some((word, word.as_bytes()));
        }
        let (_, tail) = scan::Class::<PAIR, false>::cut(tail);
        self.0 = behind(tail);
        Some((word, text.split_at(text.len() - tail.len()).0))
    }
}

impl<'a> Iterator for Entries<'a> {
    type Item = (request::Text<'a>, request::Text<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(rest) = self.0.strip_prefix(b"&") {
            self.0 = rest;
        }
        if self.0.is_empty() {
            return None;
        }
        Some((self.name(), self.value()?))
    }
}

/// the pairs behind a value that ends in front of `tail`
#[inline(always)]
const fn next(tail: &[u8]) -> Option<&[u8]> {
    match tail {
        [] => Some(tail),
        [b'&', rest @ ..] => Some(rest),
        _ => None,
    }
}

fn behind(tail: &[u8]) -> &[u8] {
    tail.strip_prefix(b"&").unwrap_or(tail)
}
