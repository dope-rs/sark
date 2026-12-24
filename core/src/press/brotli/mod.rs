use crate::reply;
use o3::data::bytes::write;

mod command;
mod fresh;
mod pen;
mod print;
mod state;
mod stored;
mod table;
pub(super) use stored::Stored;

/// takes a text in the parts it is written in, and finds what has come before by its part
pub(crate) struct Coder {
    table: table::Table,
    print: print::Print,
    state: state::State,
    short: Vec<u8>,
    is_short: bool,
}

pub(crate) enum Pack<'p, B> {
    Short(&'p [u8]),
    Whole(Packed<'p, B>),
    Over,
}

pub(crate) struct Packed<'p, B> {
    pub(crate) coder: &'p mut Coder,
    pub(crate) body: &'p B,
}

impl<B: reply::Body<M>, M> reply::Body<M> for Packed<'_, B> {
    const MEDIA: &'static reply::Media = B::MEDIA;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        out.run(head);
        let start = out.size();
        if self.coder.print(out).is_ok() {
            return Ok(());
        }
        use crate::press::brotli::stored::{END, front};
        out.cut(start);
        out.run(front(self.coder.state.at, 1));
        self.body.parts(out).transpose()?;
        out.run([END]);
        Ok(())
    }

    /// a text is mostly packed to a third, or a fourth
    fn guess(&self) -> usize {
        self.coder.state.at as usize / 4
    }
}

impl Coder {
    pub(super) fn new() -> Self {
        Self {
            table: table::Table::new(),
            print: print::Print::new(),
            state: state::State::BLANK,
            short: vec![0; reply::Offer::LEAST],
            is_short: false,
        }
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn take(&mut self, parts: impl write::Phrase) {
        use crate::press::brotli::pen::Pen;
        if self.is_short || self.state.is_over() {
            return self.state.refuse();
        }
        let Self { state, table, .. } = self;
        let mut pen = Pen {
            state: *state,
            table,
        };
        let Ok(()) = parts.stream(&mut pen);
        *state = pen.state;
    }

    /// a short text goes out as it is, a longer one that is not made of our constants is none for this coder
    pub(crate) const fn plain(&mut self) -> Option<&mut Self> {
        if self.is_short {
            return Some(self);
        }
        self.state.refuse();
        None
    }

    pub(crate) const fn is_over(&self) -> bool {
        self.state.is_over()
    }

    fn short<B: reply::Body<M>, M>(&mut self, body: &B) -> Option<usize> {
        use std::mem::take;
        self.state.next(&mut self.table);
        let mut short = take(&mut self.short);
        self.is_short = true;
        let size = {
            let mut sheet = reply::Sheet::from((&mut *self, short.as_mut_slice()));
            let is_whole = matches!(body.parts(&mut sheet), Some(Ok(())));
            is_whole.then_some(sheet.size())
        };
        self.is_short = false;
        self.short = short;
        size.filter(|_size| !self.is_over())
    }

    pub(crate) fn pack<'p, B: reply::Body<M>, M>(&'p mut self, body: &'p B) -> Pack<'p, B> {
        if body.least() < reply::Offer::LEAST
            && let Some(size) = self.short(body)
        {
            return Pack::Short(&self.short[..size]);
        }
        self.whole(body).map_or(Pack::Over, Pack::Whole)
    }

    /// takes all of a body, if it is one for this coder
    pub(super) fn whole<'p, B: reply::Body<M>, M>(
        &'p mut self,
        body: &'p B,
    ) -> Option<Packed<'p, B>> {
        self.state.next(&mut self.table);
        let result = body.parts(&mut (&mut *self, [].as_mut_slice()).into());
        if !matches!(result, Some(Ok(()))) || self.is_over() {
            return None;
        }
        self.state = self.state.end(&mut self.table);
        Some(Packed { coder: self, body })
    }

    fn print(&mut self, out: &mut reply::Sheet<'_>) -> Result<(), print::Bulky> {
        use crate::press::brotli::table::COMMANDS;
        let state::State {
            count, said, at, ..
        } = self.state;
        let commands = &self.table.commands[..count as usize % COMMANDS];
        let letters = &self.table.letters;
        self.print.run(commands, letters, said as usize, at, out)
    }
}
