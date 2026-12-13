use core::ops::Deref;
use o3::mem::{Rejected, slot};

use crate::body::{
    self, admit,
    credit::{self, Domain, Ledger},
    flow,
};

pub struct Loan<T, O: Domain> {
    pub(crate) value: T,
    pub(in crate::body) origin: O,
}

impl<T, O: Domain> Loan<T, O> {
    pub fn get(&self) -> &T {
        &self.value
    }

    pub fn borrow(&mut self) -> Loan<&mut T, O> {
        Loan {
            value: &mut self.value,
            origin: self.origin,
        }
    }

    pub fn product<P, H>(self, prefix: P, head: H) -> Loan<slot::Product<(), P, H, T>, O> {
        Loan {
            value: slot::Product {
                tag: (),
                prefix,
                head,
                body: self.value,
            },
            origin: self.origin,
        }
    }
}

impl<Tag: Copy, P, H, B, O: Domain> Loan<slot::Product<Tag, P, H, B>, O> {
    pub fn body(&mut self) -> Loan<&mut B, O> {
        Loan {
            value: &mut self.value.body,
            origin: self.origin,
        }
    }

    pub fn into_parts(self) -> (P, H, Loan<B, O>) {
        let Self { value, origin } = self;
        let slot::Product {
            prefix, head, body, ..
        } = value;
        (
            prefix,
            head,
            Loan {
                value: body,
                origin,
            },
        )
    }
}

impl<T: body::Release, O: Domain> Loan<T, O> {
    pub fn release(self) -> credit::Release<O> {
        credit::Release::new(self.value.amount(), self.origin)
    }
}

impl<T: Deref, O: Domain> Deref for Loan<T, O> {
    type Target = T::Target;

    fn deref(&self) -> &Self::Target {
        self.value.deref()
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Codec<'d>, B: admit::Extent, O: Domain>
    Loan<
        &mut flow::Receiver<
            'd,
            C,
            I,
            R,
            admit::Open,
            <<C as flow::Codec<'d>>::Buffer as flow::Buffer<'d>>::Credit,
            B,
        >,
        O,
    >
{
    pub fn try_exact(self, len: usize) -> Result<(), body::Error> {
        self.value.length.try_exact(len)
    }
}

impl<'d, I: Copy, R: Copy, C: flow::Buffer<'d>, O: Domain>
    Loan<flow::Receiver<'d, C, I, R, admit::Buffered>, O>
{
    pub fn admit<E: credit::Evidence>(
        self,
        ledger: &mut Ledger<'_, O>,
        event: &mut E,
    ) -> flow::Receiver<'d, C, I, R, admit::Buffered> {
        ledger.admit(self.value.account.into(), event);
        self.value
    }
}

type Next<T, U, O> = body::Transition<Loan<U, O>, T>;

fn transition<T, U, O: Domain>(
    result: body::Transition<U, T>,
    origin: O,
) -> Next<Loan<T, O>, U, O> {
    match result {
        Ok(value) => Ok(Loan { value, origin }),
        Err(rejected) => {
            let (value, error) = rejected.into_parts();
            Err(Rejected::new(Loan { value, origin }, error))
        }
    }
}

impl<'d, C: flow::Buffer<'d>, I: Copy, R: Copy, O: Domain> Loan<flow::Receiver<'d, C, I, R>, O> {
    pub fn try_buffered(self) -> Next<Self, flow::Receiver<'d, C, I, R, admit::Buffered>, O> {
        transition(self.value.try_buffered(), self.origin)
    }
}

impl<'d, C: flow::Codec<'d>, I: Copy, R: Copy, O: Domain> Loan<flow::Receiver<'d, C, I, R>, O> {
    pub fn try_close(self) -> Next<Self, flow::Receiver<'d, C, I, R, admit::Finished>, O> {
        transition(self.value.try_into(), self.origin)
    }
}
