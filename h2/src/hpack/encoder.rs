use crate::hpack;
use o3::data::bytes::write;
use sark::{files, reply};
use std::cell;

/// what the answer that is being written adds to the table
#[derive(Clone, Copy, Default)]
struct Next {
    rows: u8,
    /// what they take beside the date, whose room is taken before
    room: hpack::Room,
    /// the last of them is the line behind its body
    has_tail: bool,
    /// it says how large the table is
    is_told: bool,
}

impl Next {
    #[inline(always)]
    const fn is_none(self) -> bool {
        self.rows == 0 && !self.is_told
    }
}

/// writes the heads of answers by what the table of their peer holds
pub(crate) struct Encoder {
    /// said beside the date whenever that goes in letters: a connection may serve more than one name
    pub(crate) alt: Option<&'static reply::Line>,
    pub(crate) far: hpack::Far,
    /// how the last length went that only its body told: the next such is laid so
    pub(crate) last: cell::Cell<hpack::Way>,
    next: cell::Cell<Next>,
}

impl Default for Encoder {
    fn default() -> Self {
        Self {
            alt: None,
            far: hpack::Far::default(),
            last: cell::Cell::new(hpack::Way::Keep),
            next: cell::Cell::default(),
        }
    }
}

impl Encoder {
    /// a block begins: what one before it has noted and never sent is forgotten, whoever dropped it
    #[inline(always)]
    pub(crate) fn open(&self) {
        if !self.next.get().is_none() {
            self.lost();
        }
    }

    #[cold]
    fn lost(&self) {
        self.next.set(Next::default());
        self.far.lost();
    }

    /// what a block says of the table in front of its lines, if that has another size now
    pub(crate) fn update(&self) -> Option<&'static write::Fixed<16>> {
        let next = self.next.get();
        let text = self.far.limit.update().filter(|_text| !next.is_told)?;
        self.next.set(Next {
            is_told: true,
            ..next
        });
        Some(text)
    }

    /// one row more, if there is that much room
    fn row(&self, room: hpack::Room) -> Option<Next> {
        let next = self.next.get();
        let room = next.room.and(room);
        self.far.has_room(room).then_some(Next {
            rows: next.rows + 1,
            room,
            ..next
        })
    }

    pub(crate) fn line(&self, line: &'static reply::Line) -> hpack::Way {
        if let Some(row) = self.ends(line) {
            return hpack::Way::Row(row);
        }
        if let Some(next) = self.row(hpack::Room::row(line.weight))
            && let name = hpack::Name::new(next.rows)
            && self.far.held.keep(line, name).is_ok()
        {
            self.next.set(next);
            return hpack::Way::Keep;
        }
        hpack::Way::Plain
    }

    /// the row of a line, behind those that this answer adds
    #[inline(always)]
    pub(crate) fn ends(&self, line: &'static reply::Line) -> Option<u8> {
        Some(self.far.held.line(line)? + self.next.get().rows)
    }

    /// the line behind a body
    pub(crate) fn tail(&self, line: &'static reply::Line) -> hpack::Way {
        let way = self.line(line);
        self.next.set(Next {
            has_tail: way == hpack::Way::Keep,
            ..self.next.get()
        });
        way
    }

    /// that line goes out by itself after all, when nobody knows what other answers have added
    pub(crate) fn skip(&self) {
        let next = self.next.get();
        if next.has_tail
            && let Some(line) = self.far.held.undo(hpack::Name::new(next.rows))
        {
            self.next.set(Next {
                rows: next.rows - 1,
                room: next.room.less(hpack::Room::row(line.weight)),
                has_tail: false,
                ..next
            });
        }
    }

    pub(crate) fn date(&self) -> hpack::Way {
        let next = self.next.get();
        if let Some(name) = self.far.held.date.get().row() {
            return hpack::Way::Row(name + next.rows);
        }
        if self.far.limit.size() == 0 {
            return hpack::Way::Plain;
        }
        let rows = next.rows + 1;
        self.far.held.date.set(hpack::Name::new(rows));
        self.next.set(Next { rows, ..next });
        hpack::Way::Keep
    }

    /// a fact that has no row gets one, if there is a place and room for it
    #[inline(always)]
    pub(crate) fn tell<K>(&self, place: Option<hpack::Free<'_, K>>) -> hpack::Way {
        if let Some(place) = place
            && let Some(next) = self.row(place.room)
        {
            place.take(hpack::Name::new(next.rows));
            self.next.set(next);
            return hpack::Way::Keep;
        }
        hpack::Way::Plain
    }

    #[inline(always)]
    fn fact<K>(&self, known: Result<u8, Option<hpack::Free<'_, K>>>) -> hpack::Way {
        match known {
            Ok(row) => hpack::Way::Row(row + self.next.get().rows),
            Err(place) => self.tell(place),
        }
    }

    pub(crate) fn length(&self, size: u64) -> hpack::Way {
        self.fact(self.far.held.size(size))
    }

    pub(crate) fn tag(&self, tag: files::Tag) -> hpack::Way {
        self.fact(self.far.held.tag(tag))
    }

    pub(crate) fn changed(&self, second: u64) -> hpack::Way {
        self.fact(self.far.held.time(second))
    }

    /// the answer goes out, and its head before any other
    #[inline(always)]
    pub(crate) fn sent(&mut self) {
        let next = *self.next.get_mut();
        if !next.is_none() {
            self.turn(next);
        }
    }

    #[inline(never)]
    fn turn(&mut self, next: Next) {
        self.next = cell::Cell::default();
        if next.is_told {
            self.far.limit.sent();
        }
        self.far.sent(next.rows, next.room);
    }
}
