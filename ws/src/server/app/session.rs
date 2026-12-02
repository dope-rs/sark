use o3::buffer::storage::Shared;
use std::convert::Infallible;

use o3::buffer::{resident, segments, storage::NonEmpty, write::{self, consume::Consume as _}};
use sark_core::duplex::{self, Directive};

use crate::server::{ConnState, Phase, WS_MAX_ACC, WS_MAX_FRAME, output::Output};

use super::{Sink, frames::Frames};

/// The existing frame engine after a carrier commits its opening response.
pub struct Session<H: Sink> {
    user: H,
    state: ConnState<()>,
    limit: usize,
}

mod sealed {
    pub trait Session {}
}

impl<H: Sink> sealed::Session for Session<H> {}

pub trait Upgrade: sealed::Session {
    type Handler: Sink;

    fn handler(&self) -> &Self::Handler;
}

impl<H: Sink> Upgrade for Session<H> {
    type Handler = H;

    fn handler(&self) -> &H {
        &self.user
    }
}

impl<H: Sink> Session<H> {
    pub fn new(user: H, max_frame_payload: usize, max_message_size: usize) -> Self {
        Self {
            user,
            state: ConnState {
                phase: Phase::Active,
                ..ConnState::new(max_message_size)
            },
            limit: max_frame_payload.min(WS_MAX_FRAME),
        }
    }

    fn complete<'d>(
        &mut self,
        out: Output<'_>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive {
        let state = &mut self.state;
        let body = out.into_parts(state);
        let resume = matches!(state.phase, Phase::MessageTooBig | Phase::Rejected(_))
            || (state.phase == Phase::Active
                && ((body.is_some() && (state.eof || !state.acc.is_empty()))
                    || state
                        .inbound
                        .required()
                        .is_some_and(|need| need <= state.acc.remaining())));
        *pending = body.map(|body| segments::raw::Data::from(NonEmpty::<Shared<resident::State<'d>>>::from(body)));
        if state.phase == Phase::Closed {
            Directive::FinishSession
        } else if resume {
            Directive::Activate
        } else {
            Directive::Wait
        }
    }
}

impl<'d, H: Sink> duplex::Session<'d> for Session<H> {
    fn receive(
        &mut self,
        input: segments::raw::Data<'d, (), Infallible>,
        output: write::raw::Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive {
        if self.state.phase != Phase::Active {
            return self.activate(output, scratch, pending);
        }
        let mut out = Output::new(output);
        let frames = Frames::new(&self.user, self.limit);
        for chunk in &input {
            if self.state.phase != Phase::Active {
                break;
            }
            if self.state.acc.is_empty() && chunk.len() <= WS_MAX_ACC {
                self.state.phase = frames.chunk(scratch, &mut self.state, chunk, &mut out);
            } else if frames.append(&mut self.state, chunk) && out.body.is_none() {
                frames.drive(&mut self.state, &mut out);
            }
        }
        self.complete(out, pending)
    }

    fn finish(
        &mut self,
        output: write::raw::Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive {
        self.state.eof = true;
        self.activate(output, scratch, pending)
    }

    fn activate(
        &mut self,
        output: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive {
        let mut out = Output::new(output);
        Frames::new(&self.user, self.limit).pump(&mut self.state, &mut out);
        self.complete(out, pending)
    }
}
