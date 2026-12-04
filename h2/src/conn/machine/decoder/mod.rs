use core::{iter, mem::MaybeUninit, ops::ControlFlow, task::Poll};

use o3::{
    buffer::{self, hold, resident, storage},
    mem,
};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::section::{rules, state::Selected};

use crate::{
    conn,
    conn::{
        event,
        ingress::{header, headers, input},
        machine::ops::state,
        outputs,
    },
    frame::{self, layout, numbers},
};

mod admit;
mod chain;
mod complete;
mod frames;
mod fresh;
pub mod raw;
mod settings;

struct Complete;

impl From<Complete> for frame::Block {
    fn from(_: Complete) -> Self {
        Self::End
    }
}

pub(in crate::conn::machine) fn scope<'a, 'd, R, F, A, E, S>(
    input: &mut input::FrameInput<'d, storage::Shared<resident::State<'d>>>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    mut event: mem::raw::Vacant<'a, event::Event<'d, R, Selected<F>, F::Block, E>>,
    source: &S,
    budget: &resident::Budget<'d>,
    consumed: &mut usize,
) -> Result<Poll<()>, conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    A: rules::Push,
    E: event::Evidence,
    S: hold::raw::Retain<'d>,
{
    loop {
        let bytes = &source.as_ref()[*consumed..];
        let max = state.local.max_frame_size;
        if input.is_ready()
            && input.bytes.is_empty()
            && headers.pending().is_none()
            && let Some((wire, payload)) = bytes.split_first_chunk::<{ frame::HEADER_LEN }>()
        {
            let kind = wire[3];
            let flags = wire[4];
            if kind == numbers::Type::Headers as u8
                && flags & (numbers::Flags::PADDED | numbers::Flags::PRIORITY) == 0
                && flags & numbers::Flags::END_HEADERS != 0
            {
                let header = layout::Header::read(wire).map_err(|error| {
                    conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
                })?;
                if header.length.into_u32() <= max.into_u32()
                    && let Some(payload) = payload.get(..header.length.into_usize())
                {
                    let stream = header.try_stream().map_err(conn::Error::ParseError)?;
                    let boundary = if header.flags.contains(numbers::Flags::END_STREAM) {
                        Boundary::End
                    } else {
                        Boundary::More
                    };
                    event = match admit::handle::<R, F, storage::Shared<resident::State<'d>>, A, E>(
                        header::Input::Borrowed(payload, consumed),
                        headers,
                        state,
                        egress,
                        event,
                        stream,
                        (boundary, Complete),
                    )? {
                        ControlFlow::Continue(()) => return Ok(Poll::Ready(())),
                        ControlFlow::Break(event) => event,
                    };
                    continue;
                }
            } else if kind == numbers::Type::Data as u8 {
                let header = layout::Header::read(wire).map_err(|error| {
                    conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
                })?;
                let total = frame::HEADER_LEN + header.length.into_usize();
                if header.length.into_u32() <= max.into_u32() && bytes.len() >= total {
                    let mut source = input.borrowed(source, budget, *consumed, consumed)?;
                    return state
                        .receive(header, &mut source, event, egress)
                        .map(|()| Poll::Ready(()));
                }
            } else if kind == numbers::Type::Settings as u8 && flags & numbers::Flags::ACK != 0 {
                let header = layout::Header::read(wire).map_err(|error| {
                    conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
                })?;
                if header.length == numbers::Length::ZERO && header.stream_id.is_zero() {
                    frames::acknowledge::<R, F, storage::Shared<resident::State<'d>>, E>(
                        headers, state, event, header,
                    )?;
                    *consumed += frame::HEADER_LEN;
                    return Ok(Poll::Ready(()));
                }
            }
        }
        event = match frames::step::<R, F, _, A, E>(
            input,
            headers,
            state,
            egress,
            event,
            &mut iter::empty(),
        )? {
            ControlFlow::Continue(()) => return Ok(Poll::Ready(())),
            ControlFlow::Break(event) => event,
        };
        if bytes.is_empty() {
            return Ok(Poll::Pending);
        }
        let count = input.wire_prefix(bytes, max)?;
        let end = *consumed + count.get();
        let view = buffer::View::new(source)
            .try_get(*consumed..end)
            .map_err(hold::Error::from)?;
        let choice = crate::INGRESS_RETENTION.can_share(view.len(), &view);
        let mut owner = MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
        if choice {
            S::try_retain(view, budget, &mut owner)?;
        } else {
            S::try_copy(view, budget, &mut owner)?;
        }
        // SAFETY: the successful Retain operation initialized this owner once.
        input
            .push(unsafe { owner.assume_init() })
            .map_err(input::Full::reject)?;
        *consumed = end;
    }
}

pub(in crate::conn::machine) fn prepare<R: crate::Role>(
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'_>,
    blocked: &mut bool,
) -> Result<(), conn::Error> {
    if state.active_streams.reset_len() != 0 {
        state.flush_resets(&mut egress.outbound);
    }
    egress.outbound.check().map_err(|cause| {
        *blocked = true;
        conn::Error::from(cause)
    })?;
    Ok(())
}

pub(in crate::conn::machine) fn finish<T>(
    egress: &mut outputs::Egress<'_>,
    blocked: &mut bool,
    result: Result<T, conn::Error>,
) -> Result<T, conn::Error> {
    let result = result.and_then(|value| {
        egress
            .outbound
            .check()
            .map(|()| value)
            .map_err(conn::Error::from)
    });
    *blocked = result.as_ref().is_err_and(|error| error.is_pressure());
    result
}
