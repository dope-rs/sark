use crate::body::{
    admit,
    credit::{self, Amount, Balance, Domain, Loan, Origin},
    flow,
};
use sark_http::request::Id;

pub struct Ledger<'a, O: Domain> {
    retained: &'a mut O::Total,
    origin: O,
}

impl<O: Origin> Ledger<'_, O> {
    pub const fn retained(&self) -> Amount {
        *self.retained
    }

    pub fn open<'d, C: flow::Codec<'d>, I: Copy, R: Copy>(
        &self,
        id: Id<'d>,
        track: admit::Track<admit::Open>,
    ) -> Loan<flow::Receiver<'d, C, I, R>, O> {
        Loan {
            value: flow::Receiver::open(id, track),
            origin: self.origin,
        }
    }

    pub fn start<'d, C: flow::Buffer<'d>, I: Copy, R: Copy>(
        &self,
        track: admit::Track<admit::Open>,
    ) -> Loan<flow::Receiver<'d, C, I, R>, O> {
        Loan {
            value: track.into(),
            origin: self.origin,
        }
    }

    pub fn empty<'d, C: flow::Buffer<'d>, I: Copy, R: Copy>(
        &self,
        empty: admit::Empty,
    ) -> Loan<flow::Receiver<'d, C, I, R, admit::Buffered>, O> {
        Loan {
            value: empty.into(),
            origin: self.origin,
        }
    }

    pub fn finish<'d, C: flow::Codec<'d>, I: Copy, R: Copy>(
        &self,
        id: Id<'d>,
        empty: admit::Empty,
    ) -> Loan<flow::Receiver<'d, C, I, R, admit::Finished>, O> {
        Loan {
            value: C::empty::<I, R>(id, empty),
            origin: self.origin,
        }
    }
}

impl<'a, O: Domain> Ledger<'a, O> {
    pub(super) fn new(retained: &'a mut O::Total, origin: O) -> Self {
        Self { retained, origin }
    }

    pub(crate) fn admit<E: credit::Evidence>(&mut self, amount: Amount, event: &mut E) {
        self.retained.debit(amount);
        amount.released(event, credit::Disposition::Admitted);
    }

    pub(in crate::body) fn amount(&mut self) -> &mut O::Total {
        self.retained
    }
}
