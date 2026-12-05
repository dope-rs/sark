use o3::alloc::{self, array};

use crate::segment::{Capture, Field, Order, ValueKind, state};

pub(in crate::segment) struct Table<'d> {
    pub(in crate::segment) fields: &'d [Field<'d>],
    pub(in crate::segment) order: Order,
    pub(in crate::segment) next: usize,
    pub(in crate::segment) values: Vec<Option<state::Value>>,
    pub(in crate::segment) comma: bool,
}

impl<'d> Table<'d> {
    pub(in crate::segment) fn try_values(
        fields: &[Field<'_>],
    ) -> Result<Vec<Option<state::Value>>, alloc::Error> {
        Ok(array::raw::Block::try_new(fields.len(), ())?
            .repeat_with(Option::default)
            .into_vec())
    }

    pub(in crate::segment) fn finish(&mut self, capture: Capture, end: usize, kind: ValueKind) {
        if let Some((field, value)) = capture.finish(end, kind) {
            // SAFETY: Name admits this field in selection.fields. The values table has the
            // same fixed length; Capture retains a vacant slot until this value completes.
            *unsafe { self.values.get_unchecked_mut(field) } = Some(value);
        }
        self.comma = true;
    }
}
