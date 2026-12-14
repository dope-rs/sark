use o3::buffer::storage::{NonEmpty, Shared};
use std::{convert::Infallible, ops};

use dope_quic::wire::{stream::Id, varint};
use o3::buffer::{resident, segments};
use sark_core::manifold::stream::Boundary;

use crate::{
    Source,
    conn::{
        self, event,
        io::{ingress::wait, sealed},
    },
    frame,
    link::Status,
};

mod inputs;
pub use inputs::Receive;
pub(super) use inputs::Segment;

pub(in crate::conn) struct Recv<'d> {
    pub(in crate::conn) buf: sealed::Buf<'d>,
    pub(in crate::conn) decoder: frame::Decoder,
    pub(in crate::conn) token: event::Token,
    pub(in crate::conn) boundary: Boundary,
    credit: conn::CreditMode,
    pub(in crate::conn) wait: Option<wait::Member>,
    pub(in crate::conn) wait_lane: wait::Lane,
}

const _: () = assert!(
    size_of::<Recv<'static>>() == size_of::<sealed::Buf<'static>>() + 6 * size_of::<usize>()
);

impl<'d> Recv<'d> {
    pub(in crate::conn) fn try_new(
        pool: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
        token: event::Token,
    ) -> Result<Self, conn::Error> {
        Ok(Self {
            buf: sealed::Buf::try_new(pool)?,
            decoder: frame::Decoder::default(),
            token,
            boundary: Boundary::More,
            credit: conn::CreditMode::Open,
            wait: None,
            wait_lane: wait::Lane::Ready,
        })
    }

    pub(in crate::conn) fn verify(
        &self,
        supplied: Option<event::Token>,
    ) -> Result<(), conn::Error> {
        if let Some(actual) = supplied.filter(|token| *token != self.token) {
            return Err(conn::Error::TokenMismatch {
                expected: self.token.raw(),
                actual: actual.raw(),
            });
        }
        Ok(())
    }

    pub(in crate::conn) const fn has_credit(&self) -> bool {
        matches!(self.credit, conn::CreditMode::Held)
    }

    pub(in crate::conn) fn closed(&self, id: Id) -> Result<Status, conn::Error> {
        if !self.buf.is_empty() || self.has_credit() {
            return Err(conn::Error::StreamResidual {
                stream_id: id.get(),
                buffered: self.buf.len(),
                held: self.credit,
            });
        }
        Ok(Status::Open)
    }

    pub(in crate::conn) fn decode_frame(
        &mut self,
        total: usize,
        limit: usize,
    ) -> Result<frame::Read<'_, segments::raw::Cursor<'_, 'd, Infallible>>, frame::ParseError> {
        self.decoder.decode(
            &self.buf,
            total,
            limit,
            matches!(self.boundary, Boundary::End),
        )
    }

    pub(in crate::conn) fn frame_error(
        &self,
        stream: Id,
        total: usize,
        cause: frame::ParseError,
    ) -> Result<(), conn::Error> {
        match cause {
            frame::ParseError::NeedMore
            | frame::ParseError::VarInt(varint::Error::Underflow { .. }) => match self.boundary {
                Boundary::End => Err(conn::Error::Incomplete {
                    stream_id: stream.get(),
                    buffered: total,
                    cause,
                }),
                Boundary::More => Ok(()),
            },
            _ => Err(conn::Error::Parse(cause)),
        }
    }

    pub(super) fn append(&mut self, extent: Extent<impl Segment<'d>>) -> Result<(), conn::Error> {
        if extent.len != 0
            && let Some(source) = extent.source
        {
            let credit = extent.credit;
            if self.credit != credit && (credit == conn::CreditMode::Open || !self.buf.is_empty()) {
                return Err(conn::Error::ReceiveState {
                    buffered: self.buf.len(),
                    held: self.credit,
                });
            }
            self.buf.push(source.retain()?)?;
            self.credit = credit;
        }
        if extent.boundary == Boundary::End {
            self.boundary = Boundary::End;
        }
        Ok(())
    }

    pub(in crate::conn) fn consume(
        &mut self,
        amount: usize,
        released: &mut usize,
        budget: &mut conn::ByteBudget,
    ) -> Result<(), conn::Error> {
        self.buf.try_advance(amount).map_err(conn::Error::Consume)?;
        let held = self.has_credit();
        if self.buf.is_empty() {
            self.credit = conn::CreditMode::Open;
        }
        budget.release(amount)?;
        if held {
            *released = conn::try_add_credit(*released, amount)?;
        }
        Ok(())
    }

    /// Releases the admitted frame header while queued DATA retains its payload charge.
    pub(in crate::conn) fn take_payload(
        &mut self,
        range: ops::Range<usize>,
        mode: conn::CreditMode,
        budget: &mut conn::ByteBudget,
    ) -> Result<(Option<segments::raw::Data<'d, (), Infallible>>, usize), conn::Error> {
        let header = range.start;
        let len = range.end;
        let payload = self.buf.take_payload(range)?;
        budget.release(header)?;
        let release = match (self.credit, mode) {
            (conn::CreditMode::Open, _) => 0,
            (conn::CreditMode::Held, conn::CreditMode::Open) => len,
            (conn::CreditMode::Held, conn::CreditMode::Held) => header,
        };
        if self.buf.is_empty() {
            self.credit = conn::CreditMode::Open;
        }
        Ok((payload, release))
    }

    pub(in crate::conn) fn clear(
        &mut self,
        budget: &mut conn::ByteBudget,
    ) -> Result<usize, conn::Error> {
        let len = self.buf.len();
        budget.release(len)?;
        let release = if self.has_credit() { len } else { 0 };
        self.buf.clear();
        self.credit = conn::CreditMode::Open;
        Ok(release)
    }
}

pub(super) struct Extent<S> {
    source: Option<S>,
    len: usize,
    boundary: Boundary,
    credit: conn::CreditMode,
}
