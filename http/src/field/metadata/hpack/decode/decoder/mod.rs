pub(in crate::field::metadata::hpack::decode) mod complete;
pub(in crate::field::metadata::hpack::decode) mod literal;
pub(in crate::field::metadata::hpack::decode) mod lookup;
pub(in crate::field::metadata::hpack::decode) mod payload;
pub(in crate::field::metadata::hpack::decode) mod repr;

use crate::{
    field::metadata::{
        block::{self, buffer},
        map::record,
        section::rules,
    },
    payload::compress::dynamic,
};
use dynamic::{insert::stages, mode::Staged, plan, table};
use o3::alloc;

use crate::field::metadata::hpack::decode::{self, limit, mode};

pub struct Decoder {
    pub(in crate::field::metadata::hpack::decode) dyn_table: stages::Ready,
    pub(in crate::field::metadata::hpack::decode) core: Core,
}

pub(crate) struct Core {
    pub(in crate::field::metadata::hpack::decode) max_size_setting: usize,
    required_resize: Option<usize>,
    pub(in crate::field::metadata::hpack::decode) max_header_list_size: Option<usize>,
    pub(in crate::field::metadata::hpack::decode) name_scratch: buffer::Buffer<block::Scan>,
    pub(in crate::field::metadata::hpack::decode) value_scratch: buffer::Buffer<block::Value>,
}

impl Core {
    pub(in crate::field::metadata::hpack::decode) fn field(
        &self,
        budget: &mut limit::Budget,
    ) -> Result<(), decode::Error> {
        budget.close_resize(self.required_resize)
    }

    pub(in crate::field::metadata::hpack::decode) fn check_resize(
        &self,
    ) -> Result<(), decode::Error> {
        match self.required_resize {
            Some(limit) => Err(decode::Error::MissingResize { limit }),
            None => Ok(()),
        }
    }

    pub(in crate::field::metadata::hpack::decode) fn resize(
        &mut self,
        table: &mut stages::Ready,
        budget: &limit::Budget,
        size: usize,
    ) -> Result<(), decode::Error> {
        let limit = self.required_resize.unwrap_or(self.max_size_setting);
        budget.admit_resize(size, limit)?;
        table.edit().set_limit(size);
        self.required_resize = None;
        Ok(())
    }

    pub(super) fn decode_to<M: mode::Kind, A: rules::Push>(
        &mut self,
        table: stages::Ready,
        mut input: &[u8],
        budget: &mut limit::Budget,
        sink: &mut M,
    ) -> Result<stages::Ready, M::Error> {
        match complete::run::<M, A>(self, table, &mut input, budget, sink) {
            complete::Outcome::Complete(table) => {
                self.check_resize()?;
                Ok(table)
            }
            complete::Outcome::Integer(..) | complete::Outcome::Literal(..) => {
                Err(decode::Error::NeedMore.into())
            }
            complete::Outcome::Failed(cause) => Err(cause),
        }
    }
}

impl Decoder {
    pub(crate) fn budget(&self) -> limit::Budget {
        limit::Budget::new(self.core.max_header_list_size)
    }

    pub fn try_from(plan: plan::Plan<Staged>, initial: usize) -> Result<Self, alloc::Error> {
        let table = plan.try_table(initial)?;
        Ok(Self::from_table(table, initial))
    }

    fn from_table(table: table::Table<Staged>, max: usize) -> Self {
        Self {
            dyn_table: stages::Ready::new(table),
            core: Core {
                max_size_setting: max,
                required_resize: None,
                max_header_list_size: None,
                name_scratch: buffer::Buffer::new(),
                value_scratch: buffer::Buffer::new(),
            },
        }
    }

    /// Applies an acknowledged maximum. The peer's next leading size update
    /// performs any required eviction before another field can be decoded.
    pub fn set_max_size(&mut self, n: usize) {
        let limit = n.min(self.dyn_table.capacity());
        self.core.max_size_setting = limit;
        if limit < self.dyn_table.max_size() {
            self.core.required_resize = Some(
                self.core
                    .required_resize
                    .map_or(limit, |pending| pending.min(limit)),
            );
        }
    }

    pub(crate) fn finish(self) -> Result<Self, decode::Error> {
        self.core.check_resize()?;
        Ok(self)
    }

    pub fn set_max_list(&mut self, n: Option<usize>) {
        self.core.max_header_list_size = n;
    }

    pub fn dyn_size(&self) -> usize {
        self.dyn_table.current_size()
    }

    pub fn dyn_max(&self) -> usize {
        self.dyn_table.max_size()
    }

    pub fn dyn_len(&self) -> usize {
        self.dyn_table.entry_count()
    }

    pub fn dyn_get(&self, index: usize) -> Option<(record::Span<'_>, record::Span<'_>)> {
        self.dyn_table
            .field(index)
            .map(|field| (field.name().span(), field.value()))
    }

    pub fn discard(mut self, input: &[u8]) -> Result<Self, decode::Error> {
        self.dyn_table = self.core.decode_to::<(), rules::RejectPush>(
            self.dyn_table,
            input,
            &mut limit::Budget::new(None),
            &mut (),
        )?;
        Ok(self)
    }
}
