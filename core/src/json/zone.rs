#[derive(Clone, Copy, Default)]
pub(super) struct Zone(u64);

impl Zone {
    /// the bytes of a block that lie in a text, its opening quote with them
    #[inline(always)]
    pub(super) const fn next(&mut self, quotes: u64) -> u64 {
        let mut zone = quotes ^ quotes << 1;
        zone ^= zone << 2;
        zone ^= zone << 4;
        zone ^= zone << 8;
        zone ^= zone << 16;
        zone ^= zone << 32;
        zone ^= self.0;
        self.0 = (zone.cast_signed() >> 63).cast_unsigned();
        zone
    }

    pub(super) const fn is_open(self) -> bool {
        self.0 != 0
    }
}
