use crate::json;

/// a list that is being read, item by item
pub struct List<'r, 'a> {
    pub(super) from: &'r mut json::Reader<'a>,
    pub(super) is_open: bool,
    pub(super) is_first: bool,
}

impl<'a> List<'_, 'a> {
    #[inline(always)]
    pub fn item(&mut self) -> Result<Option<&mut json::Reader<'a>>, json::Error> {
        Ok(self
            .from
            .place
            .more(&mut self.is_open, &mut self.is_first, b']')?
            .then_some(&mut *self.from))
    }
}
