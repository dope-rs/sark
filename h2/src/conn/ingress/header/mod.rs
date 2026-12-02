use sark_http::field::metadata::{block, hpack::decode};

use crate::conn::event;

mod input;
mod prepared;

pub(crate) use input::Input;
pub(crate) use prepared::{Prepared, Reset};

#[repr(u8)]
#[derive(Clone, Copy)]
pub(crate) enum Validation {
    Valid,
    Rejected(event::Rejected),
}

impl Validation {
    pub(in crate::conn::ingress) fn new(
        admit: decode::Admission,
        sealed: block::Validation,
        finished: block::Validation,
    ) -> Self {
        match (admit, sealed, finished) {
            (decode::Admission::Admitted, block::Validation::Valid, block::Validation::Valid) => {
                Self::Valid
            }
            (admit, sealed, finished) => Self::Rejected(event::Rejected {
                admit,
                sealed,
                finished,
            }),
        }
    }
}

const _: () = assert!(std::mem::size_of::<Validation>() == 4 * std::mem::size_of::<bool>());

pub(crate) const fn kind(section: sark_core::manifold::stream::Section) -> block::Kind {
    match section {
        sark_core::manifold::stream::Section::Initial => block::Kind::Initial,
        sark_core::manifold::stream::Section::Trailing => block::Kind::Trailers,
    }
}
