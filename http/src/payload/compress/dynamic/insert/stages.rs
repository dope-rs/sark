use core::{marker::PhantomData, ops};

use crate::{
    field::metadata::block,
    payload::compress::dynamic::{
        insert::{self, Draft, Name, Value, write},
        table,
    },
};

/// Dynamic table ready for an insertion.
pub struct Ready(table::Table);

type Writing<'a, P, S> = (&'a mut P, Draft<&'a mut table::Table, S, false>);

/// Result of starting an owned insertion.
pub enum Begin {
    Name(Name),
    Omitted(Ready),
}

impl Ready {
    pub const fn new(table: table::Table) -> Self {
        Self(table)
    }

    pub fn begin(mut self) -> Begin {
        match self.0.try_begin() {
            Ok(_) => Begin::Name(Name::new(self.0)),
            Err(_) => Begin::Omitted(self),
        }
    }
}

impl ops::Deref for Ready {
    type Target = table::Table;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl ops::DerefMut for Ready {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// One table owner whose protocol state retains its current insertion proof.
pub struct Owner<R, N, V> {
    table: table::Table,
    phase: View<R, N, V>,
}

pub enum View<R, N, V> {
    Ready(R),
    Name(N),
    Value(V),
}

pub enum Borrowed<'a, R, N, V> {
    Ready(R, Loan<'a, Ready, R, N, V>),
    Name(N, Loan<'a, block::Scan, R, N, V>),
    Value(V, Loan<'a, block::Value, R, N, V>),
}

/// Exclusive projection of a stage and the same owner's protocol-state slot.
pub struct Loan<'a, S, R, N, V> {
    owner: &'a mut Owner<R, N, V>,
    stage: PhantomData<fn() -> S>,
}

impl<R, N, V> Owner<R, N, V> {
    pub fn new(table: table::Table, phase: R) -> Self {
        Self {
            table,
            phase: View::Ready(phase),
        }
    }

    pub fn table(&self) -> &table::Table {
        &self.table
    }

    pub fn reset(&mut self, phase: R) {
        self.phase = View::Ready(phase);
    }

    pub fn writing(
        &mut self,
    ) -> View<(), Writing<'_, N, block::Scan>, Writing<'_, V, block::Value>> {
        match &mut self.phase {
            View::Ready(_) => View::Ready(()),
            View::Name(value) => View::Name((value, Draft::new(&mut self.table))),
            View::Value(value) => View::Value((value, Draft::new(&mut self.table))),
        }
    }
}

impl<R: Copy, N: Copy, V: Copy> Owner<R, N, V> {
    pub fn view(&mut self) -> Borrowed<'_, R, N, V> {
        match self.phase {
            View::Ready(value) => Borrowed::Ready(value, Loan::new(self)),
            View::Name(value) => Borrowed::Name(value, Loan::new(self)),
            View::Value(value) => Borrowed::Value(value, Loan::new(self)),
        }
    }
}

impl<'a, S, R, N, V> Loan<'a, S, R, N, V> {
    fn new(owner: &'a mut Owner<R, N, V>) -> Self {
        Self {
            owner,
            stage: PhantomData,
        }
    }

    pub fn table(&self) -> &table::Table {
        &self.owner.table
    }
}

impl<'a, R, N, V> Loan<'a, Ready, R, N, V> {
    pub fn table_mut(&mut self) -> &mut table::Table {
        &mut self.owner.table
    }

    pub fn pending(self, phase: R) {
        self.owner.phase = View::Ready(phase);
    }

    pub fn begin(self) -> Result<Loan<'a, block::Scan, R, N, V>, insert::Capacity> {
        self.owner.table.try_begin()?;
        Ok(Loan::new(self.owner))
    }
}

impl<R, N, V> Loan<'_, block::Scan, R, N, V> {
    pub fn pending(self, phase: N) {
        self.owner.phase = View::Name(phase);
    }

    pub fn copy(self, index: usize, phase: V) -> Result<(), insert::Error> {
        self.owner.table.name().copy_name(index)?;
        self.owner.phase = View::Value(phase);
        Ok(())
    }

    pub fn set_name(self, name: block::Named<'_>, phase: V) -> Result<(), insert::Error> {
        self.owner.table.name().replace_name(name)?;
        self.owner.phase = View::Value(phase);
        Ok(())
    }

    pub fn finish(self, phase: V) -> Result<(), insert::Error> {
        self.owner.table.storage.state_mut().insert.finish()?;
        self.owner.phase = View::Value(phase);
        Ok(())
    }
}

impl<R, N, V> Loan<'_, block::Value, R, N, V> {
    pub fn pending(self, phase: V) {
        self.owner.phase = View::Value(phase);
    }

    pub fn commit(self, phase: R) {
        self.owner.table.value().commit();
        self.owner.phase = View::Ready(phase);
    }
}

impl<S: write::Phase, R, N, V> Loan<'_, S, R, N, V> {
    pub fn writer(&mut self) -> insert::Writer<'_, S> {
        insert::Writer::new(&mut self.owner.table)
    }
}

const _: () = {
    assert!(core::mem::size_of::<Ready>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Name>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Value>() == core::mem::size_of::<usize>());
};
