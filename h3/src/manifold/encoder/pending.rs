use std::mem::MaybeUninit;

use dope_quic::{
    stream::{release, send::Buffer},
    wire::stream,
};
use o3::buffer::{resident, segments, storage};
use sark_core::http::{
    owner::evidence::{self, Sink as _},
    payload::response::Destination,
};
use sark_core::{
    life::{self, exchange, response::Sink},
    manifold::task::response,
};
use std::convert::Infallible;

pub struct Initial<M: release::Mode> {
    body_bytes: usize,
    linked: M::Projection,
    copied: bool,
    state: response::State,
}

impl<M: release::Mode> Initial<M> {
    pub(super) fn new(bytes: usize, state: response::State) -> Self {
        Self {
            body_bytes: bytes,
            linked: M::Projection::default(),
            copied: false,
            state,
        }
    }

    pub(in crate::manifold) fn committed<C: Copy, O>(
        &self,
        charge: M::Projection,
        life: &mut O,
        flow: exchange::Id<C, stream::Id>,
    ) -> response::State
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        if O::ENABLED {
            if self.copied {
                Sink::new(life, flow).copied(evidence::Copy::borrowed(self.body_bytes));
            }
            life.observe(life::Event::ResponseCommitted {
                exchange: flow,
                body_bytes: self.body_bytes,
                charge: charge.into(),
                linked: self.linked.into(),
            });
        }
        match self.state {
            response::State::Complete(outcome) => response::State::Complete(outcome),
            response::State::Streaming => response::State::Streaming,
        }
    }
}

impl<'place, 'd, M: release::Mode, S> Destination<'place, 'd, S, Infallible> for Initial<M>
where
    Self: 'place,
{
    type Place = &'place mut Self;
    type Stored = Option<Buffer<'d>>;

    fn empty(_: Self::Place) -> Self::Stored {
        None
    }

    fn owned(_: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        Some(Buffer::Owned(body.into_storage()))
    }

    fn allocated(_: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        Some(Buffer::Allocated(body.into_storage()))
    }

    fn shared<const COPIED: bool>(
        output: Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored {
        if COPIED {
            output.copied = true;
        }
        Some(Buffer::from(
            segments::raw::Data::<'d, (), Infallible>::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(body)),
        ))
    }

    fn retained<const INPUT: bool>(
        output: Self::Place,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if INPUT && M::ENABLED {
            output.linked = (*body.write_charge(&mut MaybeUninit::uninit())).into();
        }
        Some(Buffer::from(body))
    }

    fn fixed<const DEFERRED: bool>(
        _: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        Some(Buffer::from(
            segments::raw::Data::<'d, (), Infallible>::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(body)),
        ))
    }
}
