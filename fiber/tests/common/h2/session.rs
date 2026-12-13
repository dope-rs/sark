use o3::buffer::storage::Shared;
use o3::buffer::{resident, segments, write};
use sark_core::manifold::duplex;
use std::convert::Infallible;

use crate::common::h2::apps::{DuplexEcho, STATIC_DUPLEX_BODY, STATIC_DUPLEX_INPUT};

impl<'d> duplex::Session<'d> for DuplexEcho<'_> {
    fn receive(
        &mut self,
        input: segments::raw::Data<'d, (), Infallible>,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        *pending = if !(&input).into_iter().flatten().eq(STATIC_DUPLEX_INPUT) {
            Some(input)
        } else {
            segments::raw::Data::new(Shared::<resident::State<'_>>::from(
                STATIC_DUPLEX_BODY.as_slice(),
            ))
        };
        duplex::Directive::FinishSession
    }

    fn finish(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        match self {
            Self::Late => {
                *pending = segments::raw::Data::new(Shared::<resident::State<'_>>::from(
                    b"late".as_slice(),
                ));
                duplex::Directive::Wait
            }
            Self::Wait => duplex::Directive::Wait,
            Self::Echo(_) => duplex::Directive::FinishOutput,
        }
    }

    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        match self {
            Self::Late | Self::Wait => duplex::Directive::FinishOutput,
            Self::Echo(_) => duplex::Directive::Wait,
        }
    }
}
