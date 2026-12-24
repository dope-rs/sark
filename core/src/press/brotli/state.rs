use crate::press::brotli::{self, command, table};

/// the last letter, and the one in front of the loose ones
#[derive(Clone, Copy)]
pub(super) struct Edge {
    pub(super) first: u8,
    pub(super) last: u8,
}

/// how far a text has been turned into commands, and the one that is still open
#[derive(Clone, Copy)]
pub(super) struct State {
    pub(super) open: command::Command,
    pub(super) said: u32,
    pub(super) count: u32,
    pub(super) at: u32,
    pub(super) event: u32,
    pub(super) lag: u32,
    pub(super) glue: u32,
    pub(super) edge: Edge,
}

/// what came has come before and goes out as a copy
pub(super) struct Taken;

pub(super) const fn place(event: u32) -> usize {
    event as usize % table::EVENTS
}

impl State {
    /// the letters of the longest text: the window that the first bit of a stream says, a zero
    pub(super) const MOST: u32 = (1 << 16) - 16;

    /// a text that is refused stays so, whatever its phrase still says
    const OVER: u32 = 1 << 31;

    pub(super) const BLANK: Self = Self {
        open: command::Command::BLANK,
        said: 0,
        count: 0,
        at: 0,
        event: 0,
        lag: 1,
        glue: 0,
        edge: Edge { first: 0, last: 0 },
    };

    pub(super) fn next(&mut self, table: &mut brotli::table::Table) {
        table.clear(self.event);
        *self = Self::BLANK;
    }

    pub(super) const fn refuse(&mut self) {
        self.at = Self::OVER;
    }

    #[inline(always)]
    pub(super) fn note(&mut self, what: u64, size: u32, end: u8, table: &mut brotli::table::Table) {
        table.log[place(self.event)] = [what, self.at.into()];
        self.edge.last = end;
        self.event += 1;
        self.at += size;
    }

    #[inline(always)]
    pub(super) fn digits(&mut self, word: u64, count: u32, table: &mut brotli::table::Table) {
        use crate::press::brotli::table::HOLE;
        let from = self.said as usize;
        let room = table.letters.get_mut(from..);
        if let Some(room) = room.and_then(<[u16]>::first_chunk_mut::<8>) {
            *room = word.to_le_bytes().map(|digit| u16::from(digit) | 1 << 8);
            room[0] = brotli::table::Table::letter(self.edge.last, word as u8);
        }
        self.said += count;
        self.open.insert += count;
        self.note(HOLE, count, b'0', table);
    }

    pub(super) fn letters(
        &mut self,
        mut before: u8,
        text: &[u8],
        table: &mut brotli::table::Table,
    ) {
        self.close(table);
        self.loose(0, table);
        let from = self.said as usize;
        if let Some(room) = table.letters.get_mut(from..from + text.len()) {
            for (place, byte) in room.iter_mut().zip(text) {
                *place = brotli::table::Table::letter(before, *byte);
                before = *byte;
            }
        }
        self.said += text.len() as u32;
        self.open.insert += text.len() as u32;
    }

    #[inline(always)]
    pub(super) fn loose(&mut self, skip: u32, table: &mut brotli::table::Table) {
        let mut before = self.edge.first;
        while self.glue != 0 {
            let event = self.event - skip - self.glue;
            let byte = (table.log[place(event)][0] >> 3) as u8;
            if let Some(room) = table.letters.get_mut(self.said as usize) {
                *room = brotli::table::Table::letter(before, byte);
            }
            before = byte;
            self.said += 1;
            self.open.insert += 1;
            self.glue -= 1;
        }
    }

    #[inline(always)]
    pub(super) fn close(&mut self, table: &mut brotli::table::Table) {
        if self.open.copy != 0 {
            self.push(table);
        }
    }

    #[inline(always)]
    pub(super) fn push(&mut self, table: &mut brotli::table::Table) {
        table.commands[self.count as usize % brotli::table::COMMANDS] = self.open;
        self.count += 1;
        self.open.insert = 0;
        self.open.copy = 0;
    }

    pub(super) const fn is_over(&self) -> bool {
        self.at > Self::MOST
            || self.event as usize > table::EVENTS - 64
            || self.count as usize > brotli::table::COMMANDS - 64
    }

    pub(super) fn end(mut self, table: &mut brotli::table::Table) -> Self {
        self.close(table);
        self.loose(0, table);
        if self.open.insert != 0 {
            self.push(table);
        }
        self
    }

    #[inline(always)]
    fn is_run(&self, source: u32, table: &brotli::table::Table) -> bool {
        const NEAR: u32 = 4;
        let first = u64::from(self.at - self.open.copy);
        for count in 1..=NEAR {
            let [one, _] = table.log[place(source.wrapping_sub(count))];
            let [two, from] = table.log[place(self.event.wrapping_sub(count))];
            if one != two {
                return false;
            }
            if from == first {
                return true;
            }
        }
        false
    }

    #[inline(always)]
    pub(super) fn start(&mut self, source: u32, size: u32, table: &mut brotli::table::Table) {
        if self.open.copy != 0 && !self.is_run(source, table) {
            self.push(table);
        }
        let [_, from] = table.log[place(source)];
        self.open.distance = self.at - from as u32;
        self.open.copy += size;
        while self.glue != 0 {
            let count = self.open.copy - size + 1;
            let [one, two] =
                [source, self.event].map(|event| table.log[place(event.wrapping_sub(count))][0]);
            if one != two {
                break;
            }
            self.open.copy += 1;
            self.glue -= 1;
        }
        if self.glue != 0 {
            self.loose(self.open.copy - size, table);
        }
    }

    #[inline(always)]
    pub(super) fn follow(
        &mut self,
        what: u64,
        size: u32,
        end: u8,
        table: &mut brotli::table::Table,
    ) -> Option<Taken> {
        let source = self.event.wrapping_sub(self.lag);
        if table.log[place(source)][0] != what {
            return None;
        }
        if self.open.copy == 0 {
            self.start(source, size, table);
        } else {
            self.open.copy += size;
        }
        self.note(what, size, end, table);
        Some(Taken)
    }

    #[inline(always)]
    pub(super) fn turn(
        &mut self,
        last: u32,
        what: u64,
        size: u32,
        end: u8,
        table: &mut brotli::table::Table,
    ) -> Option<Taken> {
        let source = last.wrapping_sub(table.rest.base);
        if source >= self.event {
            return None;
        }
        self.lag = self.event - source;
        self.start(source, size, table);
        self.note(what, size, end, table);
        Some(Taken)
    }
}
