mod policy;
pub mod rules;
pub mod state;
pub mod storage;

pub use policy::Policy;

use std::marker::PhantomData;

/// The exact header list cost of this source and scope.
pub struct ListSize<S: ?Sized, Scope> {
    size: usize,
    marker: PhantomData<fn(*mut S, *mut Scope)>,
}

impl<S: ?Sized, Scope> ListSize<S, Scope> {
    pub(in crate::http) const fn measured(size: Option<usize>) -> Option<Self> {
        match size {
            Some(size) => Some(Self {
                size,
                marker: PhantomData,
            }),
            None => None,
        }
    }

    pub const fn size(self) -> usize {
        self.size
    }
}
