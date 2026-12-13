use core::{marker::PhantomData, ops};

use o3::depot::map::ledger;

use crate::{
    field::metadata::block,
    payload::compress::dynamic::{
        insert::{self, Draft, Name, Value, Writer, write},
        mode::Staged,
        table,
    },
};

/// Dynamic table ready for an insertion.
pub struct Ready(table::Table);

type Writing<'a, P, S> = (&'a mut P, Window<'a, S>);

pub struct Window<'a, S>(ledger::Window<'a, Staged>, PhantomData<fn() -> S>);

impl<'a, S: write::Phase> Window<'a, S> {
    pub fn writer(self) -> Writer<'a, S> {
        Writer::new(self.0.writer())
    }
}

/// Result of starting an owned insertion.
pub enum Begin {
    Name(Name),
    Omitted(Ready),
}

impl Ready {
    pub const fn new(table: table::Table) -> Self {
        Self(table)
    }

    pub fn begin(self) -> Begin {
        match ledger::Active::try_begin(self.0.storage) {
            Ok(active) => Begin::Name(Name::new(active)),
            Err(rejected) => Begin::Omitted(Self(table::Table {
                storage: rejected.into_parts().0,
            })),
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
pub struct Owner<R, N, V>(ledger::Session<Staged, R, Phase<N, V>>);

#[derive(Clone, Copy)]
enum Phase<N, V> {
    Name(N),
    Value(V),
}

pub enum View<'a, N, V> {
    Ready,
    Name(Writing<'a, N, block::Scan>),
    Value(Writing<'a, V, block::Value>),
}

pub enum Borrowed<'a, R, N, V> {
    Ready(R, Idle<'a, R, N, V>),
    Name(N, Loan<'a, block::Scan, R, N, V>),
    Value(V, Loan<'a, block::Value, R, N, V>),
}

/// Exclusive projection of a stage and the same owner's protocol-state slot.
pub struct Loan<'a, S, R, N, V>(Draft<ledger::Open<'a, Staged, R, Phase<N, V>>, S>);

pub struct Idle<'a, R, N, V>(ledger::Idle<'a, Staged, R, Phase<N, V>>);

impl<R, N, V> Owner<R, N, V> {
    pub fn new(table: table::Table, phase: R) -> Self {
        Self(ledger::Session::new(table.storage, phase))
    }

    pub fn table(&self) -> table::View<'_> {
        table::View::new(self.0.table())
    }

    pub fn reset(&mut self, phase: R) {
        self.0.reset(phase);
    }

    pub fn writing(&mut self) -> View<'_, N, V> {
        match self.0.writing() {
            None => View::Ready,
            Some((Phase::Name(value), window)) => View::Name((value, Window(window, PhantomData))),
            Some((Phase::Value(value), window)) => {
                View::Value((value, Window(window, PhantomData)))
            }
        }
    }
}

impl<R: Copy, N: Copy, V: Copy> Owner<R, N, V> {
    pub fn view(&mut self) -> Borrowed<'_, R, N, V> {
        match self.0.view() {
            Err((value, idle)) => Borrowed::Ready(value, Idle(idle)),
            Ok((Phase::Name(value), active)) => Borrowed::Name(value, Loan(Draft::new(active))),
            Ok((Phase::Value(value), active)) => Borrowed::Value(value, Loan(Draft::new(active))),
        }
    }
}

impl<'a, R, N, V> Idle<'a, R, N, V> {
    pub fn table(&self) -> table::View<'_> {
        table::View::new(self.0.table())
    }

    pub fn edit(&mut self) -> table::Edit<'_, Staged> {
        table::Edit::new(self.0.table_mut())
    }

    pub fn pending(self, phase: R) {
        self.0.pending(phase);
    }

    pub fn begin(self) -> Result<Loan<'a, block::Scan, R, N, V>, ledger::Capacity> {
        Ok(Loan(Draft::begin(self.0.try_begin()?)))
    }
}

impl<R, N, V> Loan<'_, block::Scan, R, N, V> {
    pub fn table(&self) -> table::View<'_> {
        table::View::new(self.0.active.table())
    }

    pub fn pending(self, phase: N) {
        self.0.active.resume(Phase::Name(phase));
    }

    pub fn copy(mut self, index: usize, phase: V) -> Result<(), insert::Error> {
        self.0.copy_name(index)?;
        self.0.active.resume(Phase::Value(phase));
        Ok(())
    }

    pub fn set_name(mut self, name: block::Named<'_>, phase: V) -> Result<(), insert::Error> {
        self.0.replace_name(name)?;
        self.0.active.resume(Phase::Value(phase));
        Ok(())
    }

    pub fn finish(mut self, phase: V) -> Result<(), insert::Error> {
        self.0.finish_name()?;
        self.0.active.resume(Phase::Value(phase));
        Ok(())
    }
}

impl<R, N, V> Loan<'_, block::Value, R, N, V> {
    pub fn pending(self, phase: V) {
        self.0.active.resume(Phase::Value(phase));
    }

    pub fn commit(self, phase: R) {
        let flags = self.0.flags();
        self.0.active.publish(flags, phase);
    }
}

impl<S: write::Phase, R, N, V> Loan<'_, S, R, N, V> {
    pub fn writer(&mut self) -> insert::Writer<'_, S> {
        self.0.writer()
    }
}

const _: () = {
    assert!(core::mem::size_of::<Ready>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Name>() == core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Value>() == core::mem::size_of::<usize>());
};
