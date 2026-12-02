pub mod raw;

use core::convert::Infallible;

use o3::mem::slot;

use crate::body::credit::{self, raw::Loan};

pub trait Incoming: Sized {
    fn release<O: credit::Origin>(
        input: Loan<slot::Occupied<'_, Self>, O>,
    ) -> Option<credit::Release<O>>;
}

impl Incoming for Infallible {
    fn release<O: credit::Origin>(
        input: Loan<slot::Occupied<'_, Self>, O>,
    ) -> Option<credit::Release<O>> {
        match *input.get() {}
    }
}
