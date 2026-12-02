use dope::core::driver::schedule::ready::wake::table;
use std::ops::ControlFlow;

use o3::{
    buffer::storage,
    depot::{
        self,
        arena::linked::{self, fifo},
    },
};
use sark_core::manifold::{schedule, stream::Boundary};
use sark_h2::{
    conn::{self, machine::streams},
    frame::numbers::ErrorCode,
    stream,
};

use crate::{
    Reason,
    client::{
        Connection,
        receive::{self, budget},
    },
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

pub(in crate::client) struct Buffered<'d> {
    pub(in crate::client) frame: message::Frame<'d>,
    pub(in crate::client) charge: budget::Charge,
}

pub(in crate::client) struct Response<'d> {
    pub(in crate::client) target: Target,
    pub(in crate::client) http_status: Option<status::Code>,
    pub(in crate::client) grpc: bool,
    pub(in crate::client) metadata: metadata::Decoded,
    pub(in crate::client) deframer: message::Deframer<'d>,
    pub(in crate::client) message: Option<Buffered<'d>>,
}

pub(in crate::client) struct Record<'d> {
    pub(in crate::client) response: Option<Response<'d>>,
    pub(in crate::client) requests: fifo::Fifo,
    pub(in crate::client) boundary: Boundary,
}

pub(in crate::client) struct Store<'d> {
    pub(in crate::client) records: schedule::Runtime<stream::Key, Record<'d>, conn::DataBlock>,
    pub(in crate::client) requests: depot::raw::Arena<Pending>,
    pub(in crate::client) max_message_len: usize,
}

impl<'d> Store<'d> {
    pub(in crate::client) fn insert(
        &mut self,
        stream: stream::Key,
        target: Target,
    ) -> schedule::InsertResult<stream::Key, ()> {
        let slot = self.records.try_vacant(stream)?;
        let _ = slot.store(
            Record {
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
            },
            None,
        );
        Ok(())
    }

    pub(in crate::client) fn response_mut(
        &mut self,
        stream: stream::Key,
    ) -> Option<&mut Response<'d>> {
        self.records.get_mut(stream)?.response.as_mut()
    }

    pub(in crate::client) fn charges(&self) -> impl Iterator<Item = &budget::Charge> {
        self.responses()
            .filter_map(|response| Some(&response.message.as_ref()?.charge))
    }

    pub(in crate::client) fn responses(&self) -> impl Iterator<Item = &Response<'d>> {
        (0..self.records.capacity()).filter_map(|index| {
            let stream = self.records.key_at(index)?;
            self.records.get(stream)?.response.as_ref()
        })
    }

    pub(in crate::client) fn finish(&mut self, stream: stream::Key) -> Option<Response<'d>> {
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
        conn: &mut Connection<'d>,
        stream: stream::Key,
    ) -> Option<Record<'d>> {
        let entry = self.records.entry(stream)?;
        conn.cancel(stream, ErrorCode::Cancel);
        let mut record = entry.into_inner().remove();
        clear(&self.requests, &mut record.requests);
        Some(record)
    }

    pub(in crate::client) fn drive(
        &mut self,
        conn: &mut Connection<'d>,
        egress: schedule::Egress,
        input: &mut receive::Claims<'d>,
        fault: &mut receive::Fault,
        waiters: &table::Table<'d>,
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
            let Some(mut current) = self.records.front_data() else {
                break;
            };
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
                        current.into_inner().unlink::<false>();
                    }
                    report.completed += 1;
                }
                Ok(ControlFlow::Continue(false)) => {
                    current
                        .into_inner()
                        .move_to_back(schedule::WorkClass::Data.ready_lane());
                }
                Ok(ControlFlow::Break(block)) => {
                    current.activate(schedule::Activation::data(Some(block)));
                }
                Err(terminal) => {
                    clear(&self.requests, &mut record.requests);
                    let failure = match conn.streams().try_cancel(key, ErrorCode::InternalError) {
                        Ok(()) => {
                            let record = current.into_inner().remove();
                            input.cancel(record.response, waiters, fault);
                            crate::Status::from(terminal)
                        }
                        Err(error) => {
                            current.into_inner().unlink::<false>();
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

    pub(in crate::client) fn end(
        &mut self,
        conn: &mut Connection<'d>,
        input: &mut receive::Claims<'d>,
        fault: &mut receive::Fault,
        stream: stream::Key,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status> {
        let mut entry = self
            .records
            .entry(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::RequestUnknown))?;
        let record = entry.get_mut();
        if matches!(record.boundary, Boundary::End) {
            if record.response.is_none() && record.requests.is_empty() {
                entry.discard();
            }
            return Ok(());
        }
        if let Some(back) = record.requests.back() {
            match unsafe { self.requests.back_mut(back) } {
                Pending::Message { boundary, .. } => *boundary = Boundary::End,
                Pending::End => {}
            }
            record.boundary = Boundary::End;
            entry.activate(schedule::Activation::data(None));
            self.drive(conn, schedule::Egress::Unchanged, input, fault, waiters)?;
            return Ok(());
        }
        let sent = {
            let mut writer = streams::Writer::new(conn, stream)?;
            let sent = writer.send_parts(&[], &[], Boundary::End, streams::Limit::QUANTUM)?;
            if matches!(sent, ControlFlow::Continue(_)) {
                writer.finish()?;
            }
            sent
        };
        match sent {
            ControlFlow::Continue(_) => {
                record.boundary = Boundary::End;
                if record.response.is_none() {
                    entry.discard();
                }
            }
            ControlFlow::Break(block) => {
                let permit = self.requests.permit().ok_or_else(|| {
                    crate::Status::new(crate::Code::ResourceExhausted, Reason::PendingRequests)
                })?;
                let claim = permit.claim(Pending::End);
                linked::raw::Live::push_back(unsafe {
                    depot::raw::Proof::new((claim, &mut record.requests))
                });
                record.boundary = Boundary::End;
                entry.activate(schedule::Activation::data(Some(block)));
            }
        }
        Ok(())
    }

    pub(in crate::client) fn send(
        &mut self,
        conn: &mut Connection<'d>,
        input: &mut receive::Claims<'d>,
        fault: &mut receive::Fault,
        stream: stream::Key,
        mut body: storage::Shared,
        boundary: Boundary,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status> {
        let len = body.as_ref().len();
        if len > self.max_message_len {
            return Err(crate::Status::new(
                crate::Code::ResourceExhausted,
                Reason::MessageLarge,
            ));
        }
        let header = message::Frame::header(message::Compression::Plain, len as u32);
        let total = header.len() + len;
        let force = self.records.has_work();
        let mut entry = self
            .records
            .entry(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::RequestUnknown))?;
        let record = entry.get_mut();
        if matches!(record.boundary, Boundary::End) {
            return Err(crate::Status::new(
                crate::Code::Internal,
                Reason::RequestClosed,
            ));
        }
        let queued = !record.requests.is_empty() || force;
        let (used, wait) = if queued {
            (0, None)
        } else {
            match streams::Writer::try_parts(conn, stream, &header, &mut body, 0, boundary) {
                Ok(ControlFlow::Continue(used)) if used == total => {
                    record.boundary = boundary;
                    if record.response.is_none() && matches!(boundary, Boundary::End) {
                        entry.discard();
                    }
                    return Ok(());
                }
                Ok(ControlFlow::Continue(used)) => (used, None),
                Ok(ControlFlow::Break(block)) => (0, Some(block)),
                Err(error) => return Err(error.into()),
            }
        };
        let permit = self.requests.permit().ok_or_else(|| {
            crate::Status::new(crate::Code::ResourceExhausted, Reason::PendingRequests)
        })?;
        let item = Pending::Message {
            header,
            body,
            total,
            pos: used,
            boundary,
        };
        let claim = permit.claim(item);
        linked::raw::Live::push_back(unsafe {
            depot::raw::Proof::new((claim, &mut record.requests))
        });
        record.boundary = boundary;
        entry.activate(schedule::Activation::data(wait));
        if queued {
            self.drive(conn, schedule::Egress::Unchanged, input, fault, waiters)?;
        }
        Ok(())
    }
}

pub(super) fn clear(requests: &depot::raw::Arena<Pending>, queue: &mut fifo::Fifo) {
    let mut queue = unsafe { requests.queue(queue) };
    while queue.pop_front().is_some() {}
}

const _: () = {
    assert!(
        core::mem::size_of::<Option<Response<'static>>>()
            == core::mem::size_of::<Response<'static>>()
    );
    assert!(
        core::mem::size_of::<Option<Buffered<'static>>>()
            <= core::mem::size_of::<Option<message::Frame<'static>>>()
                + 2 * core::mem::size_of::<usize>()
    );
};

pub(in crate::client) enum Pending {
    Message {
        header: [u8; message::HEADER_LEN],
        body: storage::Shared,
        total: usize,
        pos: usize,
        boundary: Boundary,
    },
    End,
}

impl Pending {
    pub(in crate::client::state) fn turn<'d>(
        &mut self,
        conn: &mut Connection<'d>,
        key: stream::Key,
    ) -> Result<ControlFlow<conn::DataBlock, bool>, conn::Error> {
        let sent = match self {
            Self::Message {
                header,
                body,
                pos,
                boundary,
                ..
            } => {
                let (prefix, offset) = match header.get(*pos..) {
                    Some(prefix) => (prefix, 0),
                    None => (&[][..], *pos - header.len()),
                };
                streams::Writer::try_parts(conn, key, prefix, body, offset, *boundary)?
            }
            Self::End => {
                let mut writer = streams::Writer::new(conn, key)?;
                let sent = writer.send_parts(&[], &[], Boundary::End, streams::Limit::QUANTUM)?;
                if matches!(sent, ControlFlow::Continue(_)) {
                    writer.finish()?;
                }
                sent
            }
        };
        match (sent, self) {
            (ControlFlow::Continue(_), Self::End) => Ok(ControlFlow::Continue(true)),
            (ControlFlow::Continue(n), Self::Message { total, pos, .. }) => {
                *pos += n;
                Ok(ControlFlow::Continue(*pos == *total))
            }
            (ControlFlow::Break(block), _) => Ok(ControlFlow::Break(block)),
        }
    }
}
