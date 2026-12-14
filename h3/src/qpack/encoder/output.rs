use o3::{alloc, buffer::write::Staged};
use sark_core::http::field::{
    self,
    metadata::{integer, map::record::Entry, strings},
};

use crate::qpack::{encoder, ledger::Relative, literal, statics};

pub(crate) struct Output {
    lines: Vec<u8>,
}

impl Output {
    pub(crate) const fn new(lines: Vec<u8>) -> Self {
        Self { lines }
    }

    pub(super) fn reserve<S: field::Source>(
        &mut self,
        source: &S,
        encoding: strings::Encoding,
    ) -> Result<(), encoder::Error> {
        if let Some((bytes, _)) = const { statics::layout::<S>() }
            && matches!(encoding, strings::Encoding::Plain)
        {
            alloc::Global.try_grow(
                &mut self.lines,
                bytes + source.dates().count() * statics::DATE,
            )?;
        }
        Ok(())
    }

    pub(crate) fn use_static(&mut self, index: statics::Index) -> Result<(), encoder::Error> {
        let value = index.get();
        if value < <integer::PrefixedInt<6> as integer::Width>::MAX_PREFIX {
            alloc::raw::Vacant::try_one::<false>(&mut self.lines)?.insert(0xc0 | value as u8);
            Ok(())
        } else {
            self.index::<6>(0xc0, value)
        }
    }

    pub(super) fn use_dynamic<const POST: bool>(
        &mut self,
        index: Relative<POST>,
    ) -> Result<(), encoder::Error> {
        if POST {
            self.index::<4>(0x10, index.get())
        } else {
            self.index::<6>(0x80, index.get())
        }
    }

    fn index<const BITS: u8>(&mut self, flags: u8, value: u64) -> Result<(), encoder::Error>
    where
        integer::PrefixedInt<BITS>: integer::Width,
    {
        let index = integer::PrefixedInt::<BITS>::new(value);
        let mut out = self.writer(index.encoded_len().get())?;
        index
            .try_encode(flags, &mut out)
            .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
        out.try_complete().map_err(encoder::Error::length)?.commit();
        Ok(())
    }

    pub(crate) fn literal(
        &mut self,
        field: Entry<'_>,
        encoding: strings::Encoding,
    ) -> Result<(), encoder::Error> {
        let name = literal::Raw::try_new(field.name, encoding)?;
        let name_len = literal_len::<3>(&name)?;
        let value = literal::Raw::try_new(field.value, encoding)?;
        let size = literal_len::<7>(&value)?;
        let mut out = self.writer(sum(name_len, size)?)?;
        name.encode::<3, _>(literal_prefix(field.indexing), &mut out)
            .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
        value
            .encode::<7, _>(0, &mut out)
            .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
        out.try_complete().map_err(encoder::Error::length)?.commit();
        Ok(())
    }

    pub(crate) fn copy_static(
        &mut self,
        index: statics::Index,
        value: &[u8],
        encoding: strings::Encoding,
    ) -> Result<(), encoder::Error> {
        self.name_ref::<4>(0x50, index.get(), value, encoding)
    }

    pub(super) fn copy_dynamic<const POST: bool>(
        &mut self,
        index: Relative<POST>,
        value: &[u8],
        encoding: strings::Encoding,
    ) -> Result<(), encoder::Error> {
        if POST {
            self.name_ref::<3>(0, index.get(), value, encoding)
        } else {
            self.name_ref::<4>(0x40, index.get(), value, encoding)
        }
    }

    fn name_ref<const BITS: u8>(
        &mut self,
        prefix: u8,
        index: u64,
        value: &[u8],
        encoding: strings::Encoding,
    ) -> Result<(), encoder::Error>
    where
        integer::PrefixedInt<BITS>: integer::Width,
    {
        let index = integer::PrefixedInt::<BITS>::new(index);
        let value = literal::Raw::try_new(value, encoding)?;
        let size = literal_len::<7>(&value)?;
        let mut out = self.writer(sum(index.encoded_len().get(), size)?)?;
        index
            .try_encode(prefix, &mut out)
            .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
        value
            .encode::<7, _>(0, &mut out)
            .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
        out.try_complete().map_err(encoder::Error::length)?.commit();
        Ok(())
    }

    pub(crate) fn name(
        &mut self,
        name: &[u8],
        encoding: strings::Encoding,
        indexing: field::Indexing,
    ) -> Result<(), encoder::Error> {
        let name = literal::Raw::try_new(name, encoding)?;
        let mut out = self.writer(literal_len::<3>(&name)?)?;
        name.encode::<3, _>(literal_prefix(indexing), &mut out)
            .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
        out.try_complete().map_err(encoder::Error::length)?.commit();
        Ok(())
    }

    pub(crate) fn static_name(&mut self, index: statics::Index) -> Result<(), encoder::Error> {
        self.index::<4>(0x50, index.get())
    }

    pub(super) fn dynamic_name<const POST: bool>(
        &mut self,
        index: Relative<POST>,
    ) -> Result<(), encoder::Error> {
        if POST {
            self.index::<3>(0, index.get())
        } else {
            self.index::<4>(0x40, index.get())
        }
    }

    fn writer(&mut self, len: usize) -> Result<Staged<'_, usize>, encoder::Error> {
        Staged::try_grow(&mut self.lines, len).map_err(Into::into)
    }

    pub(crate) fn encoded<E: field::Encode>(
        &mut self,
        value: E,
        len: usize,
    ) -> Result<&[u8], encoder::Error> {
        let wire = len as u64;
        let prefix = integer::PrefixedInt::<7>::new(wire);
        let offset = prefix.encoded_len().get();
        let expected = sum(offset, len)?;
        let mut writer = self.writer(expected)?;
        prefix
            .try_encode(0, &mut writer)
            .and_then(|()| value.try_write(&mut writer))
            .map_err(|error| encoder::Error::wire(expected, error))?;
        let suffix = writer
            .try_complete()
            .map_err(encoder::Error::length)?
            .commit();
        Ok(&suffix[offset..])
    }

    pub(crate) fn into_vec(self) -> Vec<u8> {
        self.lines
    }
}

fn literal_prefix(indexing: field::Indexing) -> u8 {
    match indexing {
        field::Indexing::Allowed => 0x20,
        field::Indexing::Never => 0x30,
    }
}

fn literal_len<const BITS: u8>(literal: &literal::Raw<'_>) -> Result<usize, encoder::Error>
where
    integer::PrefixedInt<BITS>: integer::Width,
{
    let len = literal.encoded_len();
    let wire = len as u64;
    sum(
        integer::PrefixedInt::<BITS>::new(wire).encoded_len().get(),
        len,
    )
}

fn sum(left: usize, right: usize) -> Result<usize, encoder::Error> {
    left.checked_add(right)
        .ok_or(encoder::Error::Capacity { left, right })
}

const _: () = assert!(usize::BITS <= u64::BITS);
