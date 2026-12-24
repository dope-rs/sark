use o3::data::bytes::write;

/// a place for a few bytes of a head that are made on the way, which a pen copies as one word
pub struct Few([u8; 8]);

impl Few {
    pub(in crate::reply) const BLANK: [Self; 3] = [const { Self([0; 8]) }; 3];

    /// so many of these bytes, seven at the most
    #[inline(always)]
    pub fn lay(&mut self, (bytes, count): ([u8; 8], usize)) -> write::Block<'_, 8> {
        use o3::proof::range::Degree;
        self.0 = bytes;
        write::Block(&self.0, Degree::<7>::mask(count).fit())
    }
}
