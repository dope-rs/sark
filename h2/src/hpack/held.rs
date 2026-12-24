use crate::hpack;
use sark::{files, pack, reply};
use std::cell;

/// for who says more lines or lengths than the first four: the lengths all stand here then
#[derive(Default)]
struct Many {
    lines: hpack::Lines<12>,
    sizes: hpack::Facts<u16, 4, 8>,
}

/// for who asks for files
#[derive(Default)]
struct Marks {
    tags: hpack::Facts<u64, 8, 4>,
    times: hpack::Facts<u64, 4, 1>,
}

/// what stands in the table of the peer, each with the byte that names its row
pub(crate) struct Held {
    pub(crate) date: cell::Cell<hpack::Name>,
    lines: hpack::Lines<4>,
    sizes: hpack::Facts<u16, 4, 1>,
    many: cell::OnceCell<Box<Many>>,
    marks: cell::OnceCell<Box<Marks>>,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            date: cell::Cell::new(hpack::Name::NONE),
            lines: hpack::Lines::default(),
            sizes: hpack::Facts::default(),
            many: cell::OnceCell::new(),
            marks: cell::OnceCell::new(),
        }
    }
}

impl Held {
    /// nothing stands there any more
    pub(super) fn clear(&mut self) {
        self.date.set(hpack::Name::NONE);
        self.lines = hpack::Lines::default();
        self.sizes = hpack::Facts::default();
        if let Some(many) = self.many.get_mut() {
            **many = Many::default();
        }
        if let Some(marks) = self.marks.get_mut() {
            **marks = Marks::default();
        }
    }

    #[inline(always)]
    pub(crate) fn line(&self, line: &'static reply::Line) -> Option<u8> {
        let few = self.lines.find(line);
        few.or_else(|| self.many.get()?.lines.find(line))
    }

    /// a status, these lines and the date, if all have their rows
    #[inline(always)]
    pub(crate) fn usual(
        &self,
        status: u8,
        [kind, coding, vary]: [Option<&'static reply::Line>; 3],
    ) -> Option<hpack::Rows> {
        let rows = self.with(hpack::Rows::NONE.and(status), kind)?;
        let rows = self.with(rows, coding)?;
        let rows = self.with(rows, vary)?;
        Some(rows.and(self.date.get().row()?))
    }

    #[inline(always)]
    fn with(&self, rows: hpack::Rows, line: Option<&'static reply::Line>) -> Option<hpack::Rows> {
        match line {
            Some(line) => Some(rows.and(self.line(line)?)),
            None => Some(rows),
        }
    }

    /// a length is not looked for beside a body of 64 KB
    #[inline(always)]
    pub(crate) fn size(&self, size: u64) -> Result<u8, Option<hpack::Free<'_, u16>>> {
        let size = u16::try_from(size).map_err(|_range| None)?;
        match self.many.get() {
            Some(many) => many.sizes.find(size, hpack::Room::SIZE),
            None => match self.sizes.find(size, hpack::Room::SIZE) {
                Err(None) => self.many().sizes.find(size, hpack::Room::SIZE),
                known => known,
            },
        }
    }

    #[inline(always)]
    pub(crate) fn tag(&self, tag: files::Tag) -> Result<u8, Option<hpack::Free<'_, u64>>> {
        let tags = &self.marks.get_or_init(Box::default).tags;
        tags.find(tag.number(), hpack::Room::TAG)
    }

    /// a time in seconds since 1970
    #[inline(always)]
    pub(crate) fn time(&self, second: u64) -> Result<u8, Option<hpack::Free<'_, u64>>> {
        let times = &self.marks.get_or_init(Box::default).times;
        times.find(second, hpack::Room::TIME)
    }

    fn many(&self) -> &Many {
        self.many.get_or_init(|| {
            Box::new(Many {
                lines: hpack::Lines::default(),
                sizes: self.sizes.more(),
            })
        })
    }

    /// `Err`: there is no place to remember it
    pub(super) fn keep(
        &self,
        line: &'static reply::Line,
        name: hpack::Name,
    ) -> Result<(), pack::Full> {
        let kept = self.lines.keep(line, name);
        kept.or_else(|_full| self.many().lines.keep(line, name))
    }

    pub(super) fn undo(&self, name: hpack::Name) -> Option<&'static reply::Line> {
        let few = self.lines.undo(name);
        few.or_else(|| self.many.get()?.lines.undo(name))
    }

    /// the names of all, sort by sort
    pub(super) fn names(&self) -> [&[cell::Cell<hpack::Name>]; 7] {
        use std::slice::from_ref;
        let many = self.many.get();
        let many = many.map(|many| [many.lines.names(), many.sizes.names()]);
        let marks = self.marks.get();
        let marks = marks.map(|marks| [marks.tags.names(), marks.times.names()]);
        let ([lines, sizes], [tags, times]) = (many.unwrap_or_default(), marks.unwrap_or_default());
        let few = (self.lines.names(), self.sizes.names());
        [
            few.0,
            few.1,
            lines,
            sizes,
            tags,
            times,
            from_ref(&self.date),
        ]
    }
}
