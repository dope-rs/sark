use o3::{
    buffer::segments,
    mem,
};
use sark_core::{
    duplex::{self, input, machine},
    life::{self, exchange},
    manifold::{schedule, stream::Boundary},
};

use crate::{conn::{self, event}, frame::numbers, server::{payload, state::Transitions}, stream};

pub(in crate::server::task) fn push<'d, D, X, C, M>(
    responses: &mut schedule::Runtime<stream::Key, super::Response<'d, D, X>, conn::DataBlock>,
    exchange: exchange::Id<C, stream::Key>,
    data: event::DataPayload<'d>,
    boundary: Boundary,
    mode: &mut M,
) -> Result<
    std::ops::ControlFlow<(), event::DataPayload<'d>>,
    input::PushError<event::DataPayload<'d>, payload::Error>,
>
where
    D: duplex::Session<'d>,
    C: Copy,
    M: Transitions<C>,
{
    let Some(mut entry) = responses.entry(exchange.stream()) else {
        return Ok(std::ops::ControlFlow::Continue(data));
    };
    if matches!(entry.get_mut(), super::Response::Input) {
        return Ok(std::ops::ControlFlow::Continue(data));
    }
    Transitions::progress(mode, exchange);
    if matches!(boundary, Boundary::End) {
        mode.observe(life::Event::InputFinished(exchange));
    }
    let result = match entry.get_mut() {
        super::Response::Duplex { input } => {
            let result = input.push(data, boundary);
            if result.is_ok() {
                entry.activate(schedule::Activation::data(None));
            }
            super::Duplex::Applied(result)
        }
        value => value.push(data, boundary),
    };
    match result {
        super::Duplex::Applied(result) => result.map(|()| std::ops::ControlFlow::Break(())),
        super::Duplex::Other(input) => {
            input.discard();
            Ok(std::ops::ControlFlow::Break(()))
        }
    }
}

pub(in crate::server::task) const fn finish_error(error: machine::FinishError) -> numbers::ErrorCode {
    match error {
        machine::FinishError::Finished | machine::FinishError::Closed => {
            numbers::ErrorCode::ProtocolError
        }
    }
}

pub struct Buf<'d> {
    input: segments::Source<'d>,
}

impl<'d> Buf<'d> {
    pub(super) const fn new(input: segments::Source<'d>) -> Self {
        Self { input }
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = event::DataPayload<'d>;
    type Error = payload::Error;
    type Receipt = ();

    fn state(&self) -> input::Buffer {
        if self.input.is_empty() {
            input::Buffer::Empty
        } else {
            input::Buffer::Queued
        }
    }

    fn push(&mut self, input: Self::Input) -> Result<(), mem::Rejected<Self::Input, Self::Error>> {
        input.try_append(&mut self.input).map_err(|rejected| {
            let (input, error) = rejected.into_parts();
            mem::Rejected::new(input, payload::Error::Segments(error))
        })
    }

    fn take(&mut self) -> input::Take<'d, Self::Receipt> {
        let source = std::mem::take(&mut self.input);
        if source.is_empty() {
            return input::Take::Empty;
        }
        input::Take::Item {
            input: source,
            receipt: (),
        }
    }
}

/// H2 carrier storage using the protocol-neutral input reducer.
pub(in crate::server::task) type Input<'d, D> = input::State<'d, D, Buf<'d>>;

const _: () = {
    assert!(
        size_of::<Input<'static, duplex::Never>>()
            <= size_of::<segments::Source<'static>>()
                + size_of::<machine::Machine<'static, duplex::Never>>()
                + 8
    );
};
