use o3::buffer::write::Staged;
use sark_http::{
    field,
    field::metadata::{integer, map::record::Entry, strings},
};

use crate::qpack::{self, encoder, literal, statics};

pub(crate) struct Output {
    lines: Vec<u8>,
}

impl Output {
    pub(crate) const fn new(lines: Vec<u8>) -> Self {
        Self { lines }
    }

    pub(crate) fn use_static(&mut self, index: statics::Index) -> Result<(), encoder::Error> {
        let index = integer::PrefixedInt::<6>::new(index.get());
        let mut out = self.writer(index.encoded_len().get())?;
        index
            .try_encode(0xc0, &mut out)
            .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
        out.try_complete().map_err(encoder::Error::length)?.commit();
        Ok(())
    }

    pub(crate) fn use_dynamic(
        &mut self,
        index: qpack::Reference,
        base: u64,
    ) -> Result<(), encoder::Error> {
        let absolute = index.absolute();
        if absolute < base {
            let index = integer::PrefixedInt::<6>::new(base - absolute - 1);
            let mut out = self.writer(index.encoded_len().get())?;
            index
                .try_encode(0x80, &mut out)
                .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
            out.try_complete().map_err(encoder::Error::length)?.commit();
            Ok(())
        } else {
            let index = integer::PrefixedInt::<4>::new(absolute - base);
            let mut out = self.writer(index.encoded_len().get())?;
            index
                .try_encode(0x10, &mut out)
                .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
            out.try_complete().map_err(encoder::Error::length)?.commit();
            Ok(())
        }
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
        self.referenced_value::<4>(0x50, index.get(), value, encoding)
    }

    pub(crate) fn copy_dynamic(
        &mut self,
        index: qpack::Reference,
        base: u64,
        value: &[u8],
        encoding: strings::Encoding,
    ) -> Result<(), encoder::Error> {
        let absolute = index.absolute();
        if absolute < base {
            self.referenced_value::<4>(0x40, base - absolute - 1, value, encoding)
        } else {
            self.referenced_value::<3>(0, absolute - base, value, encoding)
        }
    }

    fn referenced_value<const BITS: u8>(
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
        let index = integer::PrefixedInt::<4>::new(index.get());
        let mut out = self.writer(index.encoded_len().get())?;
        index
            .try_encode(0x50, &mut out)
            .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
        out.try_complete().map_err(encoder::Error::length)?.commit();
        Ok(())
    }

    pub(crate) fn dynamic_name(
        &mut self,
        index: qpack::Reference,
        base: u64,
    ) -> Result<(), encoder::Error> {
        let absolute = index.absolute();
        if absolute < base {
            let index = integer::PrefixedInt::<4>::new(base - absolute - 1);
            let mut out = self.writer(index.encoded_len().get())?;
            index
                .try_encode(0x40, &mut out)
                .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
            out.try_complete().map_err(encoder::Error::length)?.commit();
            Ok(())
        } else {
            let index = integer::PrefixedInt::<3>::new(absolute - base);
            let mut out = self.writer(index.encoded_len().get())?;
            index
                .try_encode(0, &mut out)
                .map_err(|error| encoder::Error::wire(out.capacity(), error))?;
            out.try_complete().map_err(encoder::Error::length)?.commit();
            Ok(())
        }
    }

    fn writer(&mut self, len: usize) -> Result<Staged<&mut Vec<u8>, usize>, encoder::Error> {
        Staged::try_grow(&mut self.lines, len).map_err(Into::into)
    }

    pub(crate) fn encoded<E: field::Encode>(
        &mut self,
        value: E,
        len: usize,
    ) -> Result<&[u8], encoder::Error> {
        let wire = len as u64;
        let prefix = integer::PrefixedInt::<7>::new(wire);
        let prefix_len = prefix.encoded_len().get();
        let expected = sum(prefix_len, len)?;
        let mut writer = Staged::try_grow(&mut self.lines, expected)?;
        prefix
            .try_encode(0, &mut writer)
            .and_then(|()| value.try_write(&mut writer))
            .map_err(|error| {
                let (required, room) = error.into_parts();
                encoder::Error::WireWrite {
                    expected,
                    written: expected - room,
                    additional: required.get(),
                }
            })?;
        let suffix = writer
            .try_complete()
            .map_err(|error| {
                let (_, actual) = error.into_parts();
                encoder::Error::WireLength { expected, actual }
            })?
            .commit();
        Ok(&suffix[prefix_len..])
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
