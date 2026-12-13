use core::marker::PhantomData;

use crate::http::field::{
    self, Origin,
    metadata::{block::table, map::record},
};

pub trait Fixed<const N: usize, const ONE: bool, const RUNS: usize> {
    const TABLE: &'static table::Table<'static, N, ONE>;

    fn group(name: &[u8]) -> Option<&table::Group<'_, RUNS>>;

    fn find<F: Origin, const EXACT: bool>(
        name: &[u8],
        value: &[u8],
    ) -> Option<record::Match<usize, usize>> {
        if let Some(found) = const { Self::TABLE.declared::<F>() } {
            return found;
        }
        let group = Self::group(name)?;
        Some(record::Match {
            name: group.first(),
            exact: if EXACT { group.exact(value) } else { None },
        })
    }
}

pub trait Lines: Sized {
    type Error;

    fn fits(&self, bytes: usize) -> bool;

    fn reserve<S: field::Source>(&mut self, _: &S) -> Result<(), Self::Error> {
        Ok(())
    }

    fn admit<const FIT: bool, const RAW: bool>(
        &mut self,
        name: &[u8],
        bytes: usize,
    ) -> Result<(), Self::Error>;

    fn field<F: Origin>(&mut self, item: record::Entry<'_>) -> Result<(), Self::Error>;

    fn encoded<E: field::Encode>(
        &mut self,
        name: field::Lower<&[u8]>,
        value: E,
        bytes: usize,
        indexing: field::Indexing,
    ) -> Result<(), Self::Error>;

    fn emit<S: field::Source>(&mut self, source: S) -> Result<(), Self::Error> {
        if let Some(section) = const { S::EXACT_SECTION }
            && self.fits(section.size())
        {
            self.reserve(&source)?;
            source.emit(Fields::<_, true>(self))?;
        } else {
            source.emit(Fields::<_, false>(self))?;
        }
        Ok(())
    }
}

struct Fields<'a, L, const FIT: bool>(&'a mut L);

impl<L: Lines, const FIT: bool> Fields<'_, L, FIT> {
    fn write<F: Origin>(self, item: record::Entry<'_>) -> Result<Self, L::Error> {
        self.0.admit::<FIT, true>(item.name, item.value.len())?;
        self.0.field::<F>(item)?;
        Ok(self)
    }
}

impl<'f, L: Lines, const FIT: bool> field::Sink<'f> for Fields<'_, L, FIT> {
    type Error = L::Error;

    fn entry(self, item: field::Entry<'f>) -> Result<Self, Self::Error> {
        self.write::<record::Entry<'f>>(item.0)
    }

    fn constant<C: field::Constant>(self) -> Result<Self, Self::Error> {
        self.write::<PhantomData<C>>(C::ENTRY.as_record())
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: field::Lower<&'f [u8]>,
        value: E,
        indexing: field::Indexing,
    ) -> Result<Self, Self::Error> {
        let bytes = value.encoded_len();
        self.0.admit::<FIT, false>(name.get(), bytes)?;
        self.0.encoded(name, value, bytes, indexing)?;
        Ok(self)
    }
}
