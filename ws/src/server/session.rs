use std::convert::Infallible;

use o3::buffer::{segments, storage::NonEmpty, write};
use sark_core::manifold::duplex::{self, Directive};

use crate::server::{
    ConnState, Phase, WS_MAX_ACC, WS_MAX_FRAME,
    app::{Sink, frames::Frames},
    output::Output,
};

/// The existing frame engine after a carrier commits its opening response.
pub struct Session<H: Sink> {
    user: H,
    state: ConnState,
    limit: usize,
}

impl<H: Sink> Session<H> {
    pub fn standard(user: H) -> Self {
        Self::new(user, WS_MAX_FRAME, WS_MAX_FRAME)
    }

    pub fn new(user: H, frame: usize, message: usize) -> Self {
        Self {
            user,
            state: ConnState::new(message),
            limit: frame.min(WS_MAX_FRAME),
        }
    }

    pub fn handler(&self) -> &H {
        &self.user
    }

    fn complete<'d>(
        &mut self,
        out: Output<'_>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive {
        let action = out.settle(&mut self.state);
        *pending = out
            .body
            .map(|body| segments::raw::Data::from(NonEmpty::from(body)));
        action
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
            } else {
                frames.append(&mut self.state, chunk);
                if self.state.phase == Phase::Active && out.body.is_none() {
                    frames.drive(&mut self.state, &mut out);
                }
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
