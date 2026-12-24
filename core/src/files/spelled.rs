use crate::reply;

/// as much as is said of a usual file
const ROOM: usize = 256;

/// lines of a head that are written once and sent often, for each wire whose peers keep none
pub(super) struct Spelled([Vec<u8>; 3]);

impl Spelled {
    pub(super) fn new(facts: &impl reply::Headers) -> Self {
        use crate::reply::Wire;
        Self([Wire::One, Wire::Two, Wire::Three].map(|wire| {
            use crate::reply::Sheet;
            if wire.has_rows() {
                return Vec::new();
            }
            let mut sheet = Sheet::from(Vec::with_capacity(ROOM));
            facts.write(&mut reply::Lines::new(wire, &mut sheet));
            sheet.into()
        }))
    }

    pub(super) fn weight(&self) -> usize {
        self.0.iter().map(Vec::capacity).sum()
    }
}

impl reply::Headers for &Spelled {
    #[inline(always)]
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.spelled(&self.0);
    }
}
