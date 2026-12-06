mod buffer;
mod codec;
mod failure;
mod ingress;
mod pages;
mod receiver;
mod scalar;

pub use buffer::Buffer;
pub use codec::Codec;
pub use ingress::Ingress;
pub use pages::Pages;
pub use receiver::Receiver;

pub(super) use failure::Failure;
pub(super) use scalar::Scalar;

use crate::body::{self, admit, credit};
use o3::{buffer::segments, mem::Rejected};

type Segments<'d, I = (), R = ()> = Option<segments::raw::Data<'d, I, R>>;
type Transition<T, O, E = body::Error> = Result<T, Rejected<O, E>>;
pub type Buffered<'d, C, I = (), R = ()> =
    Receiver<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>;
pub(in crate::body) type Admission<'d, C, O, I = (), R = ()> = Transition<Buffered<'d, C, I, R>, O>;
type Loan<'a, 'd, C, I, R, P, O, B = usize> = credit::raw::Loan<
    &'a mut Receiver<'d, C, I, R, P, <<C as Codec<'d>>::Buffer as Buffer<'d>>::Credit, B>,
    O,
>;
