use crate::{press::brotli, reply};
use dope::queue;
use o3::{
    data::bytes::write,
    proof::{decimal, width},
};
use std::{convert, fmt};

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
        use std::mem::take;
        let mut writer = Writer::new(take(self));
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

    /// a few bytes take the place of others, and what stands behind them moves if they are more or fewer
    #[cold]
    #[inline(never)]
    pub fn put(mut self, (from, end): (usize, usize), bytes: impl write::Phrase) -> Self {
        let mut few = [0; 32];
        let mut few = write::Spill::new(&mut few);
        few.run(bytes);
        let (count, size) = (few.count(), self.size());
        if let Some(more) = few.live().get(end - from..) {
            self.run(more);
        }
        let text = self.text();
        text.copy_within(end..size, from + count);
        text[from..from + count].copy_from_slice(few.live());
        self.cut(size + count + from - end);
        self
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

    /// on the heap if there is more than `most` of it
    #[inline(always)]
    pub(super) fn fit(self, most: usize) -> Self {
        if self.size() > most {
            Vec::from(self).into()
        } else {
            self
        }
    }

    pub fn cut(&mut self, size: usize) {
        self.text.truncate(size);
    }

    #[inline(always)]
    pub fn finish(self) -> Option<reply::Load> {
        self.text.finish().err().map(reply::Load::from)
    }
}

#[cold]
fn blank(text: &mut [u8]) {
    for byte in text {
        if matches!(*byte, 0..=8 | 10..=31 | 127) {
            *byte = b' ';
        }
    }
}

impl Default for Sheet<'_> {
    fn default() -> Self {
        Vec::new().into()
    }
}

impl<'a> From<queue::Space<'a>> for Sheet<'a> {
    #[inline(always)]
    fn from(space: queue::Space<'a>) -> Self {
        Self {
            text: space.text(),
            press: None,
        }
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
