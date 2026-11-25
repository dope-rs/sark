use std::ops::ControlFlow;

use o3::{buffer::storage, depot::{arena::linked::fifo, raw::Arena}};
use sark_core::{
    life::session,
    manifold::{schedule, stream::Boundary},
};
use sark_h2::{conn, stream};

use crate::{
    client::{receive::{self, budget, policies}, state::output},
    message, metadata,
};
use sark_http::payload::response::status;

#[derive(Copy, Clone, PartialEq, Eq)]
pub(in crate::client) enum ResponseMode {
    Unary,
    Streaming,
}

/// The sole destination for a call's response lifetime.
#[derive(Clone, Copy)]
pub(in crate::client) enum Target {
    Unary(receive::UnaryKey),
    Streaming(receive::StreamKey),
}

impl Target {
    pub(in crate::client) const fn mode(self) -> ResponseMode {
        match self {
            Self::Unary(_) => ResponseMode::Unary,
            Self::Streaming(_) => ResponseMode::Streaming,
        }
    }
}

pub(in crate::client) struct Buffered<C: session::Storage = storage::Shared> {
    pub(in crate::client) frame: message::Frame<C>,
    pub(in crate::client) charge: budget::Charge,
}

pub(in crate::client) struct Response<C: session::Storage = storage::Shared> {
    pub(in crate::client) target: Target,
    pub(in crate::client) http_status: Option<status::Code>,
    pub(in crate::client) grpc: bool,
    pub(in crate::client) metadata: metadata::Decoded,
    pub(in crate::client) deframer: message::Deframer<C>,
    pub(in crate::client) message: Option<Buffered<C>>,
}

pub(in crate::client) struct Record<C: session::Storage = storage::Shared> {
    pub(in crate::client) response: Option<Response<C>>,
    pub(in crate::client) requests: fifo::Fifo,
    pub(in crate::client) boundary: Boundary,
}

pub(in crate::client) struct Store<C = storage::Shared>
where
    C: session::Storage,
{
    pub(in crate::client) records: schedule::Runtime<stream::Key, Record<C>, conn::DataBlock>,
    pub(in crate::client) requests: Arena<output::Pending>,
    pub(super) max_message_len: usize,
}

impl<C> Store<C>
where
    C: session::Storage,
{
    pub(in crate::client) fn insert(
        &mut self,
        stream: stream::Key,
        target: Target,
    ) -> schedule::InsertResult<stream::Key, ()> {
        let slot = self.records.try_vacant(stream)?;
        slot.store(Record {
            response: Some(Response {
                target,
                http_status: None,
                grpc: false,
                metadata: metadata::Decoded::new(),
                deframer: message::Deframer::new(self.max_message_len),
                message: None,
            }),
            requests: fifo::Fifo::new(),
            boundary: Boundary::More,
        }, None);
        Ok(())
    }

    pub(in crate::client) fn response_mut(&mut self, stream: stream::Key) -> Option<&mut Response<C>> {
        self.records.get_mut(stream)?.response.as_mut()
    }

    pub(in crate::client) fn charges(&self) -> impl Iterator<Item = &budget::Charge> {
        self.responses().filter_map(|response| Some(&response.message.as_ref()?.charge))
    }

    pub(in crate::client) fn responses(&self) -> impl Iterator<Item = &Response<C>> {
        (0..self.records.capacity()).filter_map(|index| {
            let stream = self.records.key_at(index)?;
            self.records.get(stream)?.response.as_ref()
        })
    }

    pub(in crate::client) fn finish(&mut self, stream: stream::Key) -> Option<Response<C>> {
        let mut entry = self.records.entry(stream)?;
        let record = entry.get_mut();
        let reply = record.response.take()?;
        if matches!(record.boundary, Boundary::End) && record.requests.is_empty() {
            entry.discard();
        }
        Some(reply)
    }

    pub(in crate::client) fn cancel(
        &mut self,
        conn: &mut crate::client::state::Connection<C>,
        stream: stream::Key,
    ) -> Option<Record<C>> {
        let entry = self.records.entry(stream)?;
        conn.cancel(stream, sark_h2::frame::numbers::ErrorCode::Cancel);
        let mut record = entry.into_inner().remove();
        clear(&self.requests, &mut record.requests);
        Some(record)
    }

    pub(in crate::client) fn drive<R: policies::Policy>(
        &mut self,
        conn: &mut crate::client::state::Connection<C>,
        egress: schedule::Egress,
        input: &mut receive::Assembler<C>,
        policy: &R,
    ) -> Result<schedule::Report, crate::Status> {
        while let Some(wake) = conn.flow().poll_wake() {
            self.records.wake(wake);
        }
        if egress == schedule::Egress::Released {
            self.records.wake_egress();
        }
        let mut report = schedule::Report::default();
        let mut left = self.records.len();
        while left != 0 {
            let Some(mut current) = self.records.front_data() else { break; };
            left -= 1;
            let key = current.key();
            let record = current.get_mut();
            let turn = match (unsafe { self.requests.queue(&mut record.requests) }).front_entry() {
                None => Ok(ControlFlow::Continue(true)),
                Some(mut front) => match front.get_mut().turn(conn, key) {
                    Ok(ControlFlow::Continue(true)) => {
                        front.discard();
                        Ok(ControlFlow::Continue(record.requests.is_empty()))
                    }
                    result => result,
                },
            };
            match turn {
                Ok(ControlFlow::Continue(true)) => {
                    if record.response.is_none() && matches!(record.boundary, Boundary::End) {
                        current.discard();
                    } else {
                        current.into_inner().unlink();
                    }
                    report.completed += 1;
                }
                Ok(ControlFlow::Continue(false)) => {
                    current.into_inner().move_to_back(schedule::WorkClass::Data.ready_lane());
                }
                Ok(ControlFlow::Break(block)) => {
                    current.activate(schedule::Activation::data(Some(block)));
                }
                Err(terminal) => {
                    clear(&self.requests, &mut record.requests);
                    let failure = match conn.streams().try_cancel(key, sark_h2::frame::numbers::ErrorCode::InternalError) {
                        Ok(()) => {
                            let record = current.into_inner().remove();
                            input.cancel(record.response, policy);
                            crate::Status::from(terminal)
                        }
                        Err(error) => {
                            current.into_inner().unlink();
                            crate::Status::settle(terminal, error)
                        }
                    };
                    return Err(failure);
                }
            }
            report.turns += 1;
        }
        Ok(report)
    }
}

pub(super) fn clear(requests: &Arena<output::Pending>, queue: &mut fifo::Fifo) {
    let mut queue = unsafe { requests.queue(queue) };
    while queue.pop_front().is_some() {}
}

const _: () = {
    assert!(core::mem::size_of::<Option<Response>>() == core::mem::size_of::<Response>());
    assert!(
        core::mem::size_of::<Option<Buffered>>()
            <= core::mem::size_of::<Option<message::Frame>>() + 2 * core::mem::size_of::<usize>()
    );
};
