use crate::hpack;

/// the table of the peer: written from its front to its end once, then begun anew, so no row named here has fallen out
#[derive(Default)]
pub(crate) struct Far {
    pub(crate) limit: hpack::Limit,
    /// so much of it is free, and so much of that for what is no date
    left: hpack::Room,
    most: hpack::Room,
    second: u64,
    pub(crate) held: hpack::Held,
}

impl Far {
    /// the peer named a size for its table, `low` the smallest on the way and `end` the last
    pub(crate) fn hear(&mut self, low: u32, end: u32) {
        self.limit.hear(low, end);
        if self.limit.update().is_some() {
            self.begin();
            self.day();
        }
    }

    /// a line `date` is right for one second
    pub(crate) fn at(&mut self, second: u64) {
        if self.second != second {
            self.second = second;
            self.day();
        }
    }

    /// the room of a date is taken before it is said, and a table that has none left for it is begun anew
    fn day(&mut self) {
        use crate::hpack::Name;
        self.held.date.set(Name::NONE);
        if !self.left.can_hold(hpack::Room::DATE) {
            self.begin();
        }
        self.left = self.left.less(hpack::Room::DATE);
        self.most = self.most.least(self.left);
    }

    fn begin(&mut self) {
        self.left = hpack::Room::table(self.limit.size());
        self.most = self.left.less(self.left.dates());
        self.held.clear();
    }

    pub(super) const fn has_room(&self, room: hpack::Room) -> bool {
        self.most.can_hold(room)
    }

    /// an answer is out with so many rows, which take that beside the room of a date
    pub(super) fn sent(&mut self, rows: u8, room: hpack::Room) {
        self.left = self.left.less(room);
        self.most = self.most.less(room);
        for names in self.held.names() {
            for name in names {
                name.set(name.get().sent(rows));
            }
        }
    }

    pub(super) fn lost(&self) {
        for names in self.held.names() {
            for name in names {
                name.set(name.get().lost());
            }
        }
    }
}
