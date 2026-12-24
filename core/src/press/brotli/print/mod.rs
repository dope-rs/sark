use crate::{
    press::brotli::{command, table},
    reply,
};

mod bits;
mod book;
mod count;
mod trees;

/// a text that the coder does not make smaller
pub(super) struct Bulky;

pub(super) struct Print {
    commands: Box<[command::Coded; table::COMMANDS]>,
    trees: Box<trees::Trees>,
    book: Box<book::Book>,
    spelled: book::Spelled,
}

impl Print {
    pub(super) fn new() -> Self {
        use crate::press::brotli::table::boxed;
        Self {
            commands: boxed(command::Coded::BLANK),
            trees: Box::new(trees::Trees::new()),
            book: Box::new(book::Book::BLANK),
            spelled: book::Spelled::new(),
        }
    }

    #[inline(never)]
    pub(super) fn run(
        &mut self,
        commands: &[command::Command],
        letters: &[u16; table::LETTERS],
        said: usize,
        size: u32,
        out: &mut reply::Sheet<'_>,
    ) -> Result<(), Bulky> {
        use crate::press::brotli::{command::Ring, print::count::Count};
        let mut counts = Count::BLANK;
        let mut ring = Ring::START;
        let coded = &mut self.commands[..commands.len()];
        for (command, place) in commands.iter().zip(coded.iter_mut()) {
            *place = command.coded(&mut ring);
            counts.command(place);
        }
        counts.letters(&letters[..said]);
        let letters = &letters.as_chunks().0[..said.div_ceil(4)];
        let start = out.size();
        let mut bits = out.text.bits(256 + said + 3 * commands.len());
        self.book.plant(&counts, size, &mut self.trees, &mut bits);
        self.book.spell(letters, &mut self.spelled);
        let whole = self.book.print(coded, &self.spelled, bits).finish();
        if whole.is_err() || out.size() - start >= size as usize {
            return Err(Bulky);
        }
        Ok(())
    }
}
