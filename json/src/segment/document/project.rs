use std::{ops::ControlFlow, task::Poll};

use crate::{
    Error,
    segment::{Admitted, Document, Layout, input::Split},
};

/// Keeps the source stationary while a field transfer and its worker share storage.
pub struct Project<'d, F: Layout, W = (), K = usize> {
    doc: Document<'d, F>,
    state: State<'d, W, K>,
    closing: bool,
}

enum State<'d, W, K> {
    Work(W),
    Transfer(K, Split<'d>),
}

pub struct Vacated<'a, 'd, W, K>(&'a mut State<'d, W, K>);

type Progress<'a, 'd, F, W, K> =
    ControlFlow<(K, Vacated<'a, 'd, W, K>, Admitted<'d>), (&'a Document<'d, F>, &'a mut W)>;

impl<W, K> Vacated<'_, '_, W, K> {
    pub fn put(self, worker: W) {
        *self.0 = State::Work(worker);
    }
}

impl<'d, F: Layout, W: Default, K: Copy + Into<usize>> Project<'d, F, W, K> {
    pub(in crate::segment) fn new(doc: Document<'d, F>, worker: W) -> Self {
        Self {
            doc,
            state: State::Work(worker),
            closing: false,
        }
    }

    pub fn stage(&self) -> ControlFlow<K, &W> {
        match &self.state {
            State::Work(work) => ControlFlow::Continue(work),
            State::Transfer(field, _) => ControlFlow::Break(*field),
        }
    }

    pub fn parts(&mut self) -> ControlFlow<K, (&Document<'d, F>, &mut W)> {
        match &mut self.state {
            State::Work(work) => ControlFlow::Continue((&self.doc, work)),
            State::Transfer(field, _) => ControlFlow::Break(*field),
        }
    }

    /// Begins a field transfer and gives up the preceding worker.
    pub fn select(&mut self, field: K) -> crate::Result<bool> {
        if self.closing || matches!(self.state, State::Transfer(..)) {
            return Err(Error::Invalid);
        }
        let Some(value) = self.doc.field(field.into())? else {
            return Ok(false);
        };
        self.state = State::Transfer(field, value.split()?);
        Ok(true)
    }

    pub fn reset(&mut self) {
        self.state = State::Work(W::default());
    }

    pub fn advance(
        &mut self,
        budget: &mut usize,
    ) -> crate::Result<Poll<(Vacated<'_, 'd, W, K>, Admitted<'d>)>> {
        if self.closing {
            let _ = self.retire(budget);
            return Ok(Poll::Pending);
        }
        match self.poll(budget)? {
            Poll::Pending => Ok(Poll::Pending),
            Poll::Ready(ControlFlow::Break((_, slot, input))) => Ok(Poll::Ready((slot, input))),
            Poll::Ready(ControlFlow::Continue(_)) => Err(Error::Invalid),
        }
    }

    pub fn poll(&mut self, budget: &mut usize) -> crate::Result<Poll<Progress<'_, 'd, F, W, K>>> {
        let state = &mut self.state;
        let (field, parts) = match state {
            State::Work(work) => return Ok(Poll::Ready(ControlFlow::Continue((&self.doc, work)))),
            State::Transfer(field, parts) => (field, parts),
        };
        if self.closing {
            return Err(Error::Invalid);
        }
        let Some(input) = parts.step(&self.doc.input, budget)? else {
            return Ok(Poll::Pending);
        };
        let field = *field;
        *state = State::Work(W::default());
        Ok(Poll::Ready(ControlFlow::Break((
            field,
            Vacated(state),
            Admitted { input },
        ))))
    }

    pub fn retire(&mut self, budget: &mut usize) -> Poll<()> {
        self.closing = true;
        if let State::Transfer(_, parts) = &mut self.state
            && parts.release(budget).is_pending()
        {
            return Poll::Pending;
        }
        self.doc.retire(budget)
    }
}
