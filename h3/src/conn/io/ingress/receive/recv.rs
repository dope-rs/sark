use o3::buffer::storage::{self, NonEmpty, Shared};
use std::{convert::Infallible, ops};

use dope_quic::wire::{stream::Id, varint};
use o3::buffer::{resident, segments};
use sark_core::manifold::stream::Boundary;

use crate::{
    Source,
    conn::{
        self, event,
        io::{self, ingress::wait},
    },
    frame,
};

pub trait Segment<'d>: AsRef<[u8]> + Sized {
    fn into_segment(self) -> impl Segment<'d> {
        self
    }

    fn retain(self) -> Result<Shared<resident::State<'d>>, conn::Error> {
        let owner =
            Shared::try_copy(self.as_ref()).map_err(|error| conn::Error::Build(error.into()))?;
        Ok(Shared::from(owner))
    }
}

impl<'d, T: AsRef<[u8]> + ?Sized> Segment<'d> for &T {
    fn into_segment(self) -> impl Segment<'d> {
        T::as_ref(self)
    }
}

impl<'d, T: AsRef<[u8]> + ?Sized> Segment<'d> for &mut T {
    fn into_segment(self) -> impl Segment<'d> {
        T::as_ref(self)
    }
}

impl<'d> Segment<'d> for Vec<u8> {
    fn retain(mut self) -> Result<Shared<resident::State<'d>>, conn::Error> {
        let owner = Shared::try_from(&mut self)
            .map_err(|error| conn::Error::Build(storage::BuildError::Exhausted(error)))?;
        Ok(Shared::from(owner))
    }
}

impl<'d> Segment<'d> for Shared<resident::State<'d>> {
    fn retain(self) -> Result<Self, conn::Error> {
        Ok(self)
    }
}

pub(in crate::conn) struct Recv<'d> {
    pub(in crate::conn) buf: io::raw::Buf<'d>,
    pub(in crate::conn) decoder: frame::Decoder,
    pub(in crate::conn) token: event::Token,
    pub(in crate::conn) boundary: Boundary,
    credit: conn::CreditMode,
    pub(in crate::conn) wait: Option<wait::Member>,
    pub(in crate::conn) wait_lane: wait::Lane,
}

const _: () = assert!(
    size_of::<Recv<'static>>() == size_of::<io::raw::Buf<'static>>() + 5 * size_of::<usize>()
);

impl<'d> Recv<'d> {
    pub(in crate::conn) fn try_new(
        pool: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
        token: event::Token,
    ) -> Result<Self, conn::Error> {
        Ok(Self {
            buf: io::raw::Buf::try_new(pool)?,
            decoder: frame::Decoder::default(),
            token,
            boundary: Boundary::More,
            credit: conn::CreditMode::Open,
            wait: None,
            wait_lane: wait::Lane::Ready,
        })
    }

    pub(in crate::conn) fn merge(&mut self, boundary: Boundary) {
        if matches!(boundary, Boundary::End) {
            self.boundary = Boundary::End;
        }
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

    pub(in crate::conn) const fn credit(&self) -> conn::CreditMode {
        self.credit
    }

    pub(in crate::conn) fn decode_frame(
        &self,
        stream: Id,
        limit: usize,
    ) -> Result<Option<frame::Read<'_, segments::raw::Cursor<'_, 'd, Infallible>>>, conn::Error>
    {
        let cause = match self.decoder.decode(&self.buf, limit) {
            Ok(frame) if !frame.next.is_pending() || matches!(self.boundary, Boundary::More) => {
                return Ok(Some(frame));
            }
            Ok(_) => frame::ParseError::NeedMore,
            Err(
                cause @ (frame::ParseError::NeedMore
                | frame::ParseError::VarInt(varint::Error::Underflow { .. })),
            ) => cause,
            Err(error) => return Err(conn::Error::Parse(error)),
        };
        match self.boundary {
            Boundary::End => Err(conn::Error::Incomplete {
                stream_id: stream.get(),
                buffered: self.buf.len(),
                cause,
            }),
            Boundary::More => Ok(None),
        }
    }

    pub(super) fn append(
        &mut self,
        source: impl Segment<'d>,
        len: usize,
        boundary: Boundary,
        credit: conn::CreditMode,
    ) -> Result<(), conn::Error> {
        if len != 0 {
            if self.credit != credit && (credit == conn::CreditMode::Open || !self.buf.is_empty()) {
                return Err(conn::Error::ReceiveState {
                    buffered: self.buf.len(),
                    held: self.credit,
                });
            }
            self.buf.push(source.retain()?)?;
            if credit == conn::CreditMode::Held {
                self.credit = credit;
            }
        }
        self.merge(boundary);
        Ok(())
    }

    pub(in crate::conn) fn consume(
        &mut self,
        amount: usize,
        released: &mut usize,
        budget: &mut conn::ByteBudget,
    ) -> Result<(), conn::Error> {
        let credit = self.try_advance(amount)?;
        budget.release(amount)?;
        *released = conn::try_add_credit(*released, credit)?;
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
        let release = match self.credit {
            conn::CreditMode::Open => 0,
            conn::CreditMode::Held => len,
        };
        self.buf.clear();
        self.credit = conn::CreditMode::Open;
        Ok(release)
    }

    fn try_advance(&mut self, amount: usize) -> Result<usize, conn::Error> {
        self.buf.try_advance(amount).map_err(conn::Error::Consume)?;
        let release = match self.credit {
            conn::CreditMode::Open => 0,
            conn::CreditMode::Held => amount,
        };
        if self.buf.is_empty() {
            self.credit = conn::CreditMode::Open;
        }
        Ok(release)
    }
}
