use crate::flow;
use dope_fiber::ask::part;
use std::{pin, task};

/// how many bytes of a part lie in front of the window
pub trait Chunks {
    fn count(&mut self, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<sark::Result<usize>>;
}

/// the next bytes of a body, lent until the next question
pub struct Chunk<'a, S>(pub(super) &'a mut S);

impl<S: flow::Chunks> part::Try for Chunk<'_, S> {
    const EAGER: bool = true;

    type Kind = part::Lends;
    type Part = usize;
    type Good<'l> = Option<&'l [u8]>;
    type Owned = Option<Vec<u8>>;
    type Bad = sark::Error;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<sark::Result<usize>> {
        self.get_mut().0.count(turn)
    }

    fn first<'l>(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> Option<task::Poll<sark::Result<Self::Good<'l>>>> {
        Some(pin::Pin::new(self).look(turn, loan))
    }

    fn lend<'l>(
        count: usize,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> sark::Result<Option<&'l [u8]>> {
        if count == 0 {
            return Ok(None);
        }
        Ok(turn.io.lend(count, loan).map(|bytes| &*bytes))
    }

    fn to_owned(bytes: Self::Good<'_>) -> sark::Result<Option<Vec<u8>>> {
        Ok(bytes.map(<[u8]>::to_vec))
    }
}
