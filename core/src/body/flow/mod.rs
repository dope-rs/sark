mod buffer;
mod codec;
mod failure;
mod field;
mod ingress;
mod pages;
mod receiver;
mod scalar;

pub use buffer::Buffer;
pub use codec::Codec;
pub use failure::Failure;
pub use ingress::Ingress;
pub use pages::Pages;
pub use receiver::Receiver;

pub(super) use field::Field;
pub(super) use scalar::Scalar;

use crate::body::{self, Transition, admit, credit, ingress::Error, ingress::Ranges};
use core::{
    borrow::{Borrow, BorrowMut},
    ops::Deref,
};
use o3::{
    buffer::segments,
    mem::{Rejected, slot},
};

type Segments<'d, I = (), R = ()> = Option<segments::raw::Data<'d, I, R>>;
type Closed<'d, C, I, R, A> = Receiver<'d, C, I, R, admit::Finished, A>;
type Loan<'a, 'd, C, I, R, P, O, B = usize> = credit::Loan<
    &'a mut Receiver<'d, C, I, R, P, <<C as Codec<'d>>::Buffer as Buffer<'d>>::Credit, B>,
    O,
>;

pub struct Flushed<'a, P>(slot::Occupied<'a, P>);

impl<P> Deref for Flushed<'_, P> {
    type Target = P;

    fn deref(&self) -> &P {
        &self.0
    }
}

impl<'a, P> Flushed<'a, P> {
    pub fn try_new<'d, C: Buffer<'d>>(
        mut pages: slot::Occupied<'a, P>,
        ranges: &mut Ranges,
    ) -> Result<Self, Error>
    where
        P: Ingress<'d, C>,
    {
        pages.get_mut().flush(ranges)?;
        Ok(Self(pages))
    }
}

pub struct Retained<F>(F);

impl<F: Field> Deref for Retained<F> {
    type Target = F::Storage;

    fn deref(&self) -> &Self::Target {
        self.0.storage()
    }
}

impl<T, F: Field<Storage = Option<T>>> Borrow<Option<T>> for Retained<F> {
    fn borrow(&self) -> &Option<T> {
        self
    }
}

impl<T, F: Field<Storage = Option<T>>> BorrowMut<Option<T>> for Retained<F> {
    fn borrow_mut(&mut self) -> &mut Option<T> {
        self.0.storage_mut()
    }
}

#[derive(Debug)]
pub enum PushError<O, E> {
    Body(body::Error),
    Codec(Rejected<O, E>),
}

impl<O, E> PushError<O, E> {
    pub fn discard(self) -> PushError<(), E> {
        match self {
            Self::Body(error) => PushError::Body(error),
            Self::Codec(rejected) => {
                let (source, error) = rejected.into_parts();
                drop(source);
                PushError::Codec(Rejected::new((), error))
            }
        }
    }
}
