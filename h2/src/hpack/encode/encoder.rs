use delta::buffer::{self, Storage};
use dynamic::{hash, mode, plan, table};
use o3::buffer::write::{self, consume};
use sark_http::{
    self,
    field::{
        self, Origin,
        metadata::{
            block::{
                Connect,
                encode::Fixed,
                table::{Group, Table},
            },
            hpack::statics,
            integer,
            map::record::{Entry, Match},
        },
    },
    payload::{compress::dynamic, response},
};
use table::delta;

use crate::{
    conn::outputs::wire::Wire,
    hpack::{
        capacity,
        encode::{Create, Error, Mode, fields},
    },
};

#[sark_gen::field_index(group)]
const GROUPS: [Group<'static, 1>; 52] = statics::GROUPS;

impl Fixed<61, true, 1> for Encoder {
    const TABLE: &'static Table<'static, 61, true> = &statics::TABLE;

    fn group(name: &[u8]) -> Option<&Group<'_, 1>> {
        group(name)
    }
}

fn write_index<W: write::Sink>(index: usize, out: &mut W) -> Result<bool, W::Error> {
    integer::PrefixedInt::<7>::new(index as u64).try_encode(0x80, out)?;
    Ok(false)
}

pub struct Encoder {
    journal: delta::Journal,
    max_size_setting: usize,
    pending_minimum: Option<usize>,
    pub(in crate::hpack::encode) mode: Mode,
}

impl Encoder {
    pub fn try_new(max_size: usize) -> Result<Self, capacity::Error> {
        let plan = plan::Plan::<mode::Direct>::new(max_size)?;
        let seed = hash::Seed::try_acquire().map_err(capacity::Error::Entropy)?;
        let table = plan.try_table(max_size, seed)?;
        let buffer = try_buffer(max_size).map_err(capacity::Error::Buffer)?;
        Ok(Self::from_table(table, max_size, buffer))
    }

    pub(crate) fn try_with(
        plan: plan::Plan<mode::Direct>,
        limit: usize,
        list_cap: usize,
        seed: hash::Seed,
    ) -> Result<Self, Create> {
        let maximum = limit.min(plan.capacity());
        let table = plan.try_table(maximum, seed).map_err(Create::Table)?;
        let buffer = try_buffer(list_cap).map_err(Create::Buffer)?;
        let mut encoder = Self::from_table(table, maximum, buffer);
        encoder.pending_minimum = (maximum != limit).then_some(maximum);
        Ok(encoder)
    }

    fn from_table(table: table::Table<mode::Direct>, limit: usize, buffer: Storage) -> Self {
        Self {
            journal: delta::Journal::new(table, buffer),
            max_size_setting: limit,
            pending_minimum: None,
            mode: Mode::Shortest,
        }
    }

    pub fn set_max_size(&mut self, n: usize) {
        self.apply_limit(n.min(self.journal.capacity()));
    }

    pub fn capacity(&self) -> usize {
        self.journal.capacity()
    }

    pub fn max_size(&self) -> usize {
        self.max_size_setting
    }

    fn apply_limit(&mut self, limit: usize) {
        if limit == self.max_size_setting {
            return;
        }
        self.pending_minimum = Some(
            self.pending_minimum
                .map_or(limit, |minimum| minimum.min(limit)),
        );
        self.max_size_setting = limit;
        self.journal.set_limit(limit);
    }

    pub fn set_mode(&mut self, mode: Mode) {
        self.mode = mode;
    }

    /// Retains the output prefix and rolls back this block's table changes on failure.
    pub fn try_encode<'a, I>(&mut self, headers: I, out: &mut Vec<u8>) -> Result<(), Error>
    where
        I: IntoIterator<Item = Entry<'a>>,
    {
        let mode = self.mode;
        let mut out = write::Append::new(out);
        let prefix = self.prefix(&mut out);
        let mut draft = self.journal.draft();
        let result = prefix.and_then(|()| {
            for header in headers {
                if Self::encode_field::<_, Entry<'_>>(&mut draft, header, &mut out, mode)? {
                    mode.write(header.value, &mut out)?;
                }
            }
            Ok(())
        });
        if let Err(cause) = result {
            draft.rollback();
            out.rollback();
            return Err(Error::Write(cause));
        }
        draft.finish().apply();
        self.pending_minimum = None;
        Ok(())
    }

    pub(in crate::hpack::encode) fn prefix<W: write::Sink>(
        &self,
        out: &mut W,
    ) -> Result<(), W::Error> {
        if let Some(minimum) = self.pending_minimum {
            let n = self.max_size_setting;
            if minimum != n {
                integer::PrefixedInt::<5>::new(minimum as u64).try_encode(0x20, out)?;
            }
            integer::PrefixedInt::<5>::new(n as u64).try_encode(0x20, out)?;
        }
        Ok(())
    }

    pub(crate) fn apply(&mut self) {
        self.journal.apply();
        self.pending_minimum = None;
    }

    pub(crate) fn prepare<S: field::Source>(
        &mut self,
        source: S,
        out: &mut Wire<'_>,
        limit: usize,
        connect: Connect,
        method: Option<&mut response::Method>,
    ) -> Result<(), fields::Error<consume::Error>> {
        let prefix = self.prefix(out).map_err(fields::Error::Write);
        let draft = self.journal.draft();
        if let Err(error) = prefix {
            draft.finish();
            return Err(error);
        }
        fields::emit(draft, out, limit, connect, method, source)
    }

    pub(crate) fn discard(&mut self) {
        self.journal.discard();
    }

    pub(super) fn encode_field<W: write::Sink, F: Origin>(
        draft: &mut delta::Draft<'_>,
        header: Entry<'_>,
        out: &mut W,
        mode: Mode,
    ) -> Result<bool, W::Error> {
        if header.indexing == field::Indexing::Never {
            Self::encode_name::<_, F>(draft, header.name, header.indexing, out, mode)?;
            return Ok(true);
        }
        let fixed = Self::find::<F, true>(header.name, header.value);
        if let Some(index) = fixed.as_ref().and_then(|found| found.exact) {
            return write_index(index, out);
        }
        let search = match const { F::DECLARED } {
            Some(source) => match draft.newest(source) {
                Some(true) => return write_index(statics::FIRST_DYNAMIC, out),
                miss => miss.is_some(),
            },
            None => true,
        };
        let name = fixed.map(|found| found.name);
        let (name_id, indexed) = if draft.max_size() == 0 {
            (name, false)
        } else {
            let mut query = draft.query(header);
            let dynamic = match (search, name) {
                (false, _) => Match::none(),
                (true, Some(_)) => Match {
                    exact: query.exact_index(),
                    name: None,
                },
                (true, None) => query.both_index(),
            };
            if let Some(index) = dynamic.exact {
                return write_index(statics::FIRST_DYNAMIC + index, out);
            }
            match name {
                Some(_) => (name, query.try_insert::<false>().is_ok()),
                None => (
                    dynamic.name.map(|index| statics::FIRST_DYNAMIC + index),
                    query.try_insert::<true>().is_ok(),
                ),
            }
        };
        match name_id {
            Some(index) => {
                if indexed {
                    integer::PrefixedInt::<6>::new(index as u64).try_encode(0x40, out)?;
                } else {
                    integer::PrefixedInt::<4>::new(index as u64).try_encode(0, out)?;
                }
            }
            None => {
                out.write_byte(if indexed { 0x40 } else { 0 })?;
                mode.write(header.name, out)?;
            }
        }
        Ok(true)
    }

    pub(in crate::hpack::encode) fn encode_name<W, F: Origin>(
        draft: &delta::Draft<'_>,
        name: &[u8],
        indexing: field::Indexing,
        out: &mut W,
        mode: Mode,
    ) -> Result<(), W::Error>
    where
        W: write::Sink,
    {
        let name_id = match Self::find::<F, false>(name, &[]) {
            Some(found) => Some(found.name),
            None if draft.max_size() == 0 => None,
            None => draft
                .needle_index(name)
                .map(|index| statics::FIRST_DYNAMIC + index),
        };
        let prefix = match indexing {
            field::Indexing::Allowed => 0,
            field::Indexing::Never => 0x10,
        };
        match name_id {
            Some(index) => integer::PrefixedInt::<4>::new(index as u64).try_encode(prefix, out),
            None => {
                out.write_byte(prefix)?;
                mode.write(name, out)
            }
        }
    }
}

fn try_buffer(limit: usize) -> Result<Storage, buffer::Error> {
    Storage::try_new(limit, limit / dynamic::ENTRY_OVERHEAD)
}
