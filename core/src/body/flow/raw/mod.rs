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

use crate::body::{Transition, credit};
use o3::buffer::segments;

type Segments<'d, I = (), R = ()> = Option<segments::raw::Data<'d, I, R>>;
type Loan<'a, 'd, C, I, R, P, O, B = usize> = credit::raw::Loan<
    &'a mut Receiver<'d, C, I, R, P, <<C as Codec<'d>>::Buffer as Buffer<'d>>::Credit, B>,
    O,
>;
