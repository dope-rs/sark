use crate::{press::brotli, reply};
use dope_manifold::io;
use o3::{
    data::bytes::write,
    proof::{decimal, width},
};
use std::{convert, fmt, mem};

/// where a text is written: into the room of the answer, on the heap when that is full, or to the brotli coder
pub struct Sheet<'a> {
    pub(crate) text: write::Spill<'a>,
    press: Option<&'a mut brotli::Coder>,
}

impl<'a> Sheet<'a> {
    #[inline(always)]
    pub fn json<M>(
        &mut self,
        value: &(impl crate::Encode<M> + ?Sized),
        head: impl write::Phrase,
    ) -> crate::Result<()> {
        use crate::json::{
            Writer,
            derive::{Close, Open},
        };
        let mut writer = Writer::new(mem::take(self));
        let rest = value.field(&mut writer, (head, Open::of(value)));
        writer.run((rest, Close::of(value)));
        let result;
        (*self, result) = writer.finish();
        result
    }

    #[inline(always)]
    pub fn room(&mut self, count: usize) -> Option<&mut [u8]> {
        match self.press {
            None => Some(self.text.room(count)),
            Some(_) => None,
        }
    }

    #[inline(always)]
    pub fn size(&self) -> usize {
        self.text.count()
    }

    #[inline(always)]
    pub fn text(&mut self) -> &mut [u8] {
        self.text.live()
    }

    #[inline(always)]
    pub fn run(&mut self, parts: impl write::Phrase) {
        if self.text.fit(&parts).is_ok() {
            return;
        }
        if let Some(press) = self.press.as_deref_mut() {
            press.take(parts);
        } else {
            self.text.run(parts);
        }
    }

    /// what a header says: a letter that would end its line becomes a blank
    #[inline(always)]
    pub fn value(&mut self, value: &(impl reply::Value + ?Sized)) {
        use o3::data::bytes::scan::Class;
        const LINE: u128 = !(u32::MAX as u128 | 1 << 127) | 1 << b'\t';
        let start = self.size();
        value.write(self);
        let text = &mut self.text()[start..];
        let good = Class::<LINE, false>::cut(text).0.len();
        if good != text.len() {
            blank(&mut text[good..]);
        }
    }

    #[inline(always)]
    pub(crate) fn is_over(&self) -> bool {
        self.press.as_ref().is_some_and(|press| press.is_over())
    }

    /// for a text that is not made of our constants, which a coder leaves alone
    pub(crate) fn plain(&mut self) -> Option<&mut Self> {
        if let Some(press) = &mut self.press {
            press.plain()?;
        }
        Some(self)
    }

    /// a number below a thousand in four places
    #[inline(always)]
    pub fn few<const BLANK: u8>(number: usize) -> Option<&'static [u8; 4]> {
        Few::<BLANK>::ALL.get(number)
    }

    /// a length into its five blank places in front of `end`; how many letters it took beyond them
    #[inline(always)]
    pub fn number<const BLANK: u8>(&mut self, end: usize, number: usize) -> usize {
        const {
            use crate::reply::Kind;
            assert!(Kind::WIDTH == 5)
        }
        let line = self.text.live().get_mut(..end).unwrap_or_default();
        if let Some(few) = Self::few::<BLANK>(number)
            && let Some(place) = line.last_chunk_mut()
        {
            *place = *few;
            return 0;
        }
        if let Some(five) = five::<BLANK>(number)
            && let Some(place) = line.last_chunk_mut()
        {
            *place = five;
            return 0;
        }
        let size = self.size();
        *self = long(mem::take(self), end, number);
        self.size() - size
    }

    /// how much fits where the text lies
    #[inline(always)]
    pub fn spare(&self) -> usize {
        self.text.spare()
    }

    #[inline(always)]
    pub(super) const fn is_own(&self) -> bool {
        self.text.is_heap()
    }

    pub fn cut(&mut self, size: usize) {
        self.text.truncate(size);
    }

    #[inline(always)]
    pub fn finish(self) -> Option<reply::Load> {
        self.text.finish().err().map(reply::Load::from)
    }
}

struct Few<const BLANK: u8>;

impl<const BLANK: u8> Few<BLANK> {
    const ALL: &'static [[u8; 4]; 1000] = &{
        let mut all = [[BLANK; 4]; 1000];
        let mut number = 0;
        while number < all.len() {
            let [a, b, c] = decimal::Figures::three(number as u64);
            let a = if number < 100 { BLANK } else { a };
            let b = if number < 10 { BLANK } else { b };
            all[number] = [BLANK, a, b, c];
            number += 1;
        }
        all
    };
}

/// a number of at most five figures in five places
#[inline(always)]
fn five<const BLANK: u8>(number: usize) -> Option<[u8; 5]> {
    if number >= 100_000 {
        return None;
    }
    let [_, _, a, b] = Few::<BLANK>::ALL[number / 1000];
    let [c, d, e] = decimal::Figures::three((number % 1000) as u64);
    Some([a, b, c, d, e])
}

#[cold]
fn blank(text: &mut [u8]) {
    for byte in text {
        if matches!(*byte, 0..=8 | 10..=31 | 127) {
            *byte = b' ';
        }
    }
}

/// a number of six letters or more takes the place of five, and what stands behind them moves on
#[cold]
#[inline(never)]
fn long(mut sheet: Sheet<'_>, end: usize, number: usize) -> Sheet<'_> {
    let size = sheet.size();
    sheet.run(decimal::Printer::new(number));
    let count = sheet.size() - size;
    let text = &mut sheet.text()[end - 5..];
    let mut letters = [0; decimal::Printer::<usize>::LIMIT];
    letters[..count].copy_from_slice(&text[text.len() - count..]);
    text.copy_within(5..text.len() - count, count);
    text[..count].copy_from_slice(&letters[..count]);
    sheet.cut(size + count - 5);
    sheet
}

impl Default for Sheet<'_> {
    fn default() -> Self {
        Vec::new().into()
    }
}

impl<'a, B> From<io::Space<'a, B>> for Sheet<'a> {
    #[inline(always)]
    fn from(space: io::Space<'a, B>) -> Self {
        Self {
            text: space.text(),
            press: None,
        }
    }
}

impl<'a, B> From<&'a mut io::Space<'_, B>> for Sheet<'a> {
    #[inline(always)]
    fn from(space: &'a mut io::Space<'_, B>) -> Self {
        use dope_manifold::io::Room as _;
        space.space().into()
    }
}

impl From<Vec<u8>> for Sheet<'_> {
    fn from(text: Vec<u8>) -> Self {
        Self {
            text: text.into(),
            press: None,
        }
    }
}

impl<'a> From<(&'a mut brotli::Coder, &'a mut [u8])> for Sheet<'a> {
    fn from((press, window): (&'a mut brotli::Coder, &'a mut [u8])) -> Self {
        Self {
            text: write::Spill::new(window),
            press: Some(press),
        }
    }
}

impl From<Sheet<'_>> for Vec<u8> {
    fn from(sheet: Sheet<'_>) -> Self {
        sheet.text.into()
    }
}

impl write::Stream for Sheet<'_> {
    type Error = convert::Infallible;

    #[inline(always)]
    fn append(&mut self, source: &[u8]) -> Result<(), convert::Infallible> {
        self.run(source);
        Ok(())
    }

    #[inline(always)]
    fn number<T: width::Bitwidth>(
        &mut self,
        value: &decimal::Printer<T>,
    ) -> Result<(), convert::Infallible> {
        self.run(value);
        Ok(())
    }

    #[inline(always)]
    fn flag(&mut self, value: bool) -> Result<(), convert::Infallible> {
        self.run(value);
        Ok(())
    }
}

impl write::Scribe for Sheet<'_> {
    type Error = convert::Infallible;

    #[inline(always)]
    fn put<S: write::Phrase>(&mut self, source: S) -> Result<(), convert::Infallible> {
        self.run(source);
        Ok(())
    }
}

impl fmt::Write for Sheet<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.run(text);
        Ok(())
    }
}
