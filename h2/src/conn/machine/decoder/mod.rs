use core::{iter, mem::MaybeUninit, ops::ControlFlow, task::Poll};

use crate::block::Initial;
use o3::{
    buffer::{self, hold, resident, storage},
    mem::slot,
};
use sark_core::http::field::metadata::section::rules;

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
mod control;
mod frames;
mod fresh;
mod ingress;
mod settings;

pub use ingress::Ingress;

type Slot<'a, 'd, R, F, E> = slot::Vacant<'a, event::Event<'d, R, F, E>, (), slot::Tagged>;
type Progress<'a, 'd, R, F, E> = Result<ControlFlow<Slot<'a, 'd, R, F, E>>, conn::Error>;

struct Complete;

impl From<Complete> for frame::Block {
    fn from(_: Complete) -> Self {
        Self::End
    }
}

fn scope<'a, 'd, R, F, A, E, S>(
    input: &mut input::FrameInput<'d, storage::Shared<resident::State<'d>>>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    mut event: Slot<'a, 'd, R, F, E>,
    (source, budget): (&S, &resident::Budget<'d, S::Payer>),
    consumed: &mut usize,
) -> Result<Poll<()>, conn::Error>
where
    R: Initial,
    F: rules::Policy,
    A: rules::Push,
    E: event::Evidence,
    S: hold::raw::Retain<'d>,
{
    let view = buffer::View::new(source);
    let mut bytes = view.as_slice();
    loop {
        let max = state.local.max_frame_size;
        if input.is_ready()
            && input.bytes.is_empty()
            && headers.pending().is_none()
            && let Some((wire, payload)) = bytes.split_first_chunk::<{ frame::HEADER_LEN }>()
        {
            if let Some((header, payload, tail)) = layout::Header::plain_block(wire, payload, max) {
                let stream = header.try_stream().map_err(conn::Error::ParseError)?;
                event = match admit::handle::<R, F, storage::Shared<resident::State<'d>>, A, E>(
                    header::Input::Borrowed(payload, consumed),
                    headers,
                    state,
                    egress,
                    event,
                    stream,
                    (header.boundary(), Complete),
                )? {
                    ControlFlow::Continue(()) => return Ok(Poll::Ready(())),
                    ControlFlow::Break(event) => event,
                };
                bytes = tail;
                continue;
            } else if wire[3] == numbers::Type::Data as u8 {
                let header = layout::Header::read(wire).map_err(|error| {
                    conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
                })?;
                let total = frame::HEADER_LEN + header.length.into_usize();
                if header.length.into_u32() <= max.into_u32() && bytes.len() >= total {
                    let mut source = input.borrowed(&view, budget, bytes, consumed);
                    return state
                        .receive(header, &mut source, event, egress)
                        .map(|()| Poll::Ready(()));
                }
            } else if wire[3] == numbers::Type::Settings as u8 && wire[4] & numbers::Flags::ACK != 0
            {
                let header = layout::Header::read(wire).map_err(|error| {
                    conn::Error::ParseError(numbers::ParseError::BadType(error.actual))
                })?;
                if header.length == numbers::Length::ZERO && header.stream_id.is_zero() {
                    settings::acknowledge(headers, state, header)?;
                    event.insert(event::Event::SettingsAck);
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
        let prefix = view.try_get(*consumed..end).map_err(hold::Error::from)?;
        let mut storage = MaybeUninit::uninit();
        let place = slot::Vacant::new(&mut storage);
        let owner = prefix.try_hold(*budget, crate::INGRESS_RETENTION, place)?;
        input
            .push(owner.into_inner())
            .map_err(input::Full::reject)?;
        *consumed = end;
        bytes = &bytes[count.get()..];
    }
}

pub(in crate::conn::machine) fn prepare<R: Initial>(
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'_>,
    blocked: &mut bool,
) -> Result<(), conn::Error> {
    egress.outbound.tail().retry(&mut state.active_streams);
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
    let error = match result {
        Ok(value) => match egress.outbound.check() {
            Ok(()) => {
                *blocked = false;
                return Ok(value);
            }
            Err(cause) => conn::Error::from(cause),
        },
        Err(error) => error,
    };
    *blocked = error.is_pressure();
    Err(error)
}
