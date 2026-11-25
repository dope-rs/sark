use sark_core::body::admit::Retention;

use crate::wire::{
    body::{chunked, fixed, ingress, Fragments, Payload},
    head, recv, Failure,
};

pub struct Conn<'d, R, A, S, T> {
    pub recv: recv::Buffer,
    pub framing: Framing,
    pub payload: ingress::Ingress<'d>,
    pub request: R,
    pub discard_remaining: usize,
    pub active: A,
    pub session: S,
    pub deferred_action: Option<sark_http::payload::fixed::Body<'d>>,
    pub deferred: head::Connection,
    pub transitions: T,
}

impl<'d, R: super::Request, A: super::Activity, S, T> Conn<'d, R, A, S, T> {
    pub fn can_resume(&self) -> bool {
        self.request.has_work()
            || (self.deferred == head::Connection::KeepAlive && !self.recv.is_empty())
    }

    pub fn has_work(&self) -> bool {
        self.can_resume() || self.deferred_action.is_some() || self.active.is_active()
    }
}

impl<'d, R: super::Request, A: super::Activity, S, T: crate::switch::Engine>
    Conn<'d, R, A, S, T>
{
    pub fn can_receive(&self) -> bool {
        matches!(self.transitions.mode(), crate::switch::Mode::Http)
            && matches!(self.deferred, head::Connection::Close)
            && !self.active.is_active() && self.deferred_action.is_none()
    }
}

impl<'d, R: super::Request, A: super::Activity, S>
    Conn<'d, R, A, S, crate::switch::Disabled>
{
    pub fn close_gate(&self) -> dope::manifold::network::connection::slot::types::CloseGate {
        use dope::manifold::network::connection::slot::types::CloseGate;
        if self.discard_remaining != 0 || self.has_work() {
            CloseGate::Deferred
        } else { CloseGate::Immediate }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Admitted,
    Closed,
}

pub enum Framing {
    Empty(Vec<(u32, u32)>),
    Fixed(fixed::Fixed, Vec<(u32, u32)>),
    Chunked(chunked::Chunked),
}

impl Default for Framing {
    fn default() -> Self {
        Self::Empty(Vec::new())
    }
}

impl Framing {
    fn fixed(&mut self) -> Option<&mut fixed::Fixed> {
        if let Self::Empty(ranges) = self {
            *self = Self::Fixed(fixed::Fixed::default(), core::mem::take(ranges));
        }
        match self {
            Self::Fixed(state, _) => Some(state),
            Self::Empty(_) | Self::Chunked(_) => None,
        }
    }

    fn chunked(&mut self) -> Option<&mut chunked::Chunked> {
        if let Self::Empty(ranges) = self {
            *self = Self::Chunked(chunked::Chunked::new(core::mem::take(ranges)));
        }
        match self {
            Self::Chunked(state) => Some(state),
            Self::Empty(_) | Self::Fixed(..) => None,
        }
    }

    pub fn read<'frame, 'd, R, F, const EARLY: bool>(
        &'frame mut self,
        payload: &'frame mut ingress::Ingress<'d>,
        input: crate::Input<'_>,
        body: sark_http::h1::framing::RequestBody,
        start: usize,
        limit: usize,
        fragments: &mut F,
    ) -> Result<
        core::ops::ControlFlow<
            (usize, sark_core::body::admit::Length),
            (usize, Payload<'frame, 'd>),
        >,
        Failure,
    >
    where
        R: sark_core::route::Schema,
        F: Fragments,
    {
        use core::ops::ControlFlow;
        use sark_core::body::admit::Length;
        use sark_http::h1::framing::RequestBody;

        match body {
            RequestBody::Empty => Ok(ControlFlow::Continue((start, Payload::Inline(0)))),
            RequestBody::Fixed(len)
                if EARLY && !F::READ && R::BODY_RETENTION == Retention::Discarded =>
            {
                Ok(ControlFlow::Continue((start, Payload::Inline(len))))
            }
            RequestBody::Fixed(len) => {
                let total = start.checked_add(len).ok_or(Failure::PayloadTooLarge)?;
                if let Some(bytes) = input.as_slice().get(start..total) {
                    if F::READ { F::push(fragments, bytes); }
                    Ok(ControlFlow::Continue((total, Payload::Inline(len))))
                } else {
                    let used = self.begin_fixed(
                        payload, input, start, total, R::BODY_RETENTION, fragments,
                    ).map_err(Failure::Fixed)?;
                    Ok(ControlFlow::Break((used, Length::Known(len))))
                }
            }
            RequestBody::Chunked => match self.decode(
                payload, input, start, limit, R::BODY_RETENTION, fragments,
            ).map_err(Failure::Chunk)? {
                Some(frame) => Ok(ControlFlow::Continue(frame)),
                None => Ok(ControlFlow::Break((
                    input.as_slice().len(), Length::Unknown,
                ))),
            },
        }
    }

    pub fn begin_fixed(
        &mut self,
        payload: &mut ingress::Ingress<'_>,
        input: crate::Input<'_>,
        head: usize,
        total: usize,
        keep: Retention,
        fragments: &mut impl Fragments,
    ) -> Result<usize, fixed::Error> {
        self.fixed().ok_or(fixed::Error::Bad)?.begin(
            input, head, total, keep, fragments, payload,
        )
    }

    pub fn decode<'frame, 'd>(
        &'frame mut self,
        payload: &'frame mut ingress::Ingress<'d>,
        input: crate::Input<'_>,
        head: usize,
        limit: usize,
        keep: Retention,
        fragments: &mut impl Fragments,
    ) -> Result<Option<(usize, Payload<'frame, 'd>)>, chunked::Decode> {
        self.chunked().ok_or(chunked::Decode::Framing)?.decode(
            input, head, limit, keep, fragments, payload,
        )
    }

    pub fn resume(
        &mut self,
        payload: &mut ingress::Ingress<'_>,
        input: &mut crate::Input<'_>,
        fragments: &mut impl Fragments,
        progress: &mut crate::server::deadline::Body,
    ) -> Result<Option<fixed::Complete>, Failure> {
        let done = match self {
            Self::Empty(_) => return Err(Failure::BadRequest),
            Self::Fixed(state, _) => state
                .resume(input.as_slice(), fragments, payload)
                .map_err(Failure::Fixed)?,
            Self::Chunked(state) => state
                .resume(input.as_slice(), fragments, payload)
                .map_err(Failure::Chunk)?,
        };
        *progress = crate::server::deadline::Body::Progress;
        if done.is_none() {
            input.consume_max(usize::MAX);
        }
        Ok(done)
    }

    pub fn finish(&mut self, payload: &mut ingress::Ingress<'_>) {
        let ranges = match self {
            Self::Empty(_) => return,
            Self::Fixed(_, ranges) => core::mem::take(ranges),
            Self::Chunked(state) => state.take_ranges(),
        };
        *self = Self::Empty(ranges);
        payload.reset();
    }
}

const _: () = {
    assert!(core::mem::size_of::<Framing>() == core::mem::size_of::<chunked::Chunked>());
};
