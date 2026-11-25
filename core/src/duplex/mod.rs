//! Protocol-neutral contracts for accepted byte streams.
use core::convert::Infallible;
use o3::buffer::{resident, segments, write::Slice};
type Opened<S, B, E> = Result<(S, B), (OpenError<E>, B)>;
use sark_http::field::metadata::block;

pub mod input;
pub mod machine;

use crate::{
    decode,
    decode::{exec, request::Admitted},
    route,
};

/// Failure before a carrier committed its successful establishment response.
#[repr(u8)]
pub enum OpenError<E> {
    InvalidRequest(E),
    Length,
    Unsupported,
}

/// Directional disposition causally adjacent to one session action.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Directive {
    Wait,
    Activate,
    FinishOutput,
    FinishSession,
}

#[must_use = "return this output action to the duplex machine"]
pub struct Action<'d> {
    output: segments::Shape<resident::Shared<'d>>,
    directive: Directive,
}

impl<'d> Action<'d> {
    pub const fn idle() -> Self {
        Self {
            output: segments::Shape::Empty,
            directive: Directive::Wait,
        }
    }

    pub fn send(output: impl Into<segments::Shape<resident::Shared<'d>>>) -> Self {
        Self {
            output: output.into(),
            directive: Directive::Wait,
        }
    }

    pub const fn end() -> Self {
        Self {
            output: segments::Shape::Empty,
            directive: Directive::FinishOutput,
        }
    }

    pub fn send_end(output: impl Into<segments::Shape<resident::Shared<'d>>>) -> Self {
        Self {
            output: output.into(),
            directive: Directive::FinishOutput,
        }
    }

    pub const fn close() -> Self {
        Self {
            output: segments::Shape::Empty,
            directive: Directive::FinishSession,
        }
    }

    pub fn send_close(output: impl Into<segments::Shape<resident::Shared<'d>>>) -> Self {
        Self {
            output: output.into(),
            directive: Directive::FinishSession,
        }
    }

    pub const fn activate(mut self) -> Self {
        if matches!(self.directive, Directive::Wait | Directive::Activate) {
            self.directive = Directive::Activate;
        }
        self
    }

    fn into_parts(self) -> (segments::Shape<resident::Shared<'d>>, Directive) {
        (self.output, self.directive)
    }
}

/// Established byte-stream owner retained without type erasure.
pub trait Session<'d> {
    fn receive(
        &mut self,
        input: segments::Shape<resident::Shared<'d>>,
        output: Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
    ) -> Action<'d>;

    /// Observes the peer's orderly end of the input direction exactly once.
    fn finish(&mut self, output: Slice<'_, &mut usize>, scratch: &mut Vec<u8>) -> Action<'d>;

    fn activate(&mut self, output: Slice<'_, &mut usize>, scratch: &mut Vec<u8>) -> Action<'d>;
}

/// Uninhabited session used by generated applications with no duplex routes.
pub enum Never {}

impl<'d> Session<'d> for Never {
    fn receive(
        &mut self,
        _: segments::Shape<resident::Shared<'d>>,
        _: Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
    ) -> Action<'d> {
        match *self {}
    }

    fn finish(&mut self, _: Slice<'_, &mut usize>, _: &mut Vec<u8>) -> Action<'d> {
        match *self {}
    }

    fn activate(&mut self, _: Slice<'_, &mut usize>, _: &mut Vec<u8>) -> Action<'d> {
        match *self {}
    }
}

/// Exact duplex constructor consumed by multiplexed carriers.
pub trait Application<'d>: decode::Decode<'d> {
    type Duplex: Session<'d>;

    /// Extended CONNECT capability of the route language.
    const CONNECT: block::Connect = block::Connect::Disabled;

    fn try_open<B>(
        &self,
        req: Admitted<exec::Duplex, Self::Prepared, B>,
    ) -> Opened<Self::Duplex, B, Self::Error<'d>>;
}

/// Synchronous admission whose session depends only on the state lifetime.
pub trait Route<'state, State>: Sized {
    type Request: route::Project;
    type Session: 'state;

    fn open<'req, 'd>(
        request: <Self::Request as route::Project>::View<'req, 'd>,
        state: &'state State,
    ) -> Self::Session
    where
        'd: 'req + 'state,
        Self::Session: Session<'d>;
}
const _: () = {
    assert!(core::mem::size_of::<OpenError<Infallible>>() == core::mem::size_of::<u8>());
    assert!(
        core::mem::size_of::<Action<'static>>()
            <= core::mem::size_of::<segments::Shape<resident::Shared<'static>>>()
                + core::mem::size_of::<usize>()
    );
};
