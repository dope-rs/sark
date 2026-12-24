use o3::data::bytes::write;
use sark::pack::rows;

/// a table is taken by so many bytes: less has no room for all lines of one head
const STEP: usize = 256;
const MOST: usize = rows::Entry::TABLE / STEP;

/// what a block says in front of its lines, by the steps of the table: 0, then its size, RFC 7541 4.2
static TEXTS: [write::Fixed<16>; MOST + 1] = {
    let mut texts = [write::Fixed::new(b"\x20"); MOST + 1];
    let mut at = 1;
    while at < texts.len() {
        use sark::pack::Integer;
        let (text, size) = Integer::spell(5, 0x20, (at * STEP) as u64);
        texts[at] = texts[at].and(text.split_at(size).0);
        at += 1;
    }
    texts
};

/// how much of the peer's table is ours, and whether it has heard so
pub(crate) struct Limit {
    steps: u8,
    is_said: bool,
}

impl Default for Limit {
    fn default() -> Self {
        Self {
            steps: MOST as u8,
            is_said: true,
        }
    }
}

impl Limit {
    pub(super) fn size(&self) -> u16 {
        u16::from(self.steps) * STEP as u16
    }

    /// the peer named a size for its table, `low` the smallest on the way and `end` the last
    pub(crate) fn hear(&mut self, low: u32, end: u32) {
        let steps = (end / STEP as u32).min(MOST as u32) as u8;
        if low < self.size().into() || steps != self.steps {
            *self = Self {
                steps,
                is_said: false,
            };
        }
    }

    /// what the next block has to say of it
    pub(crate) fn update(&self) -> Option<&'static write::Fixed<16>> {
        TEXTS
            .get(usize::from(self.steps))
            .filter(|_text| !self.is_said)
    }

    /// that block is out
    pub(crate) fn sent(&mut self) {
        self.is_said = true;
    }
}
