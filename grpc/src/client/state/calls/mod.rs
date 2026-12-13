use dope::core::driver::schedule::ready::wake::table;
use std::{cell::Cell, ops::ControlFlow};

use o3::{
    buffer::storage,
    depot::{
        map::keyed::exact::{self, phase},
        queue::{
            indexed::lanes::{self, entry},
            pool,
        },
    },
};
use sark_core::manifold::{
    schedule::{self, LANES},
    stream::Boundary,
};
use sark_h2::{
    conn::{self, machine::streams},
    frame::numbers::ErrorCode,
};

use crate::{
    Reason,
    client::{
        Connection,
        receive::{self, assemble::Assembler, budget},
    },
    message, metadata,
};
use sark_core::http::payload::response::status;

mod sealed;
pub(in crate::client) use sealed::Record;

type Requests = pool::Lanes<Pending>;

#[derive(Copy, Clone, PartialEq, Eq)]
pub(in crate::client) enum ResponseMode {
    Unary,
    Streaming,
}

/// The sole destination for a call's response lifetime.
#[derive(Clone, Copy, PartialEq, Eq)]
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

pub(in crate::client) fn cancel<'d>(
    entry: entry::raw::Slot<'_, crate::Key, Record<'d>, LANES, phase::Occupied>,
    requests: lanes::Position<'_, Requests>,
    conn: &mut Connection<'d>,
) -> Option<Response<'d>> {
    let key = entry.key();
    conn.cancel(key, ErrorCode::Cancel);
    let pending = entry.lane().is_some();
    let record = entry.remove();
    if pending {
        requests.lane().clear();
    }
    record.response
}

pub(in crate::client) fn finish<'d>(
    mut entry: entry::raw::Slot<'_, crate::Key, Record<'d>, LANES, phase::Occupied>,
) -> Option<Response<'d>> {
    let record = entry.get_mut();
    let reply = record.response.take()?;
    if matches!(record.boundary, Boundary::End) && entry.lane().is_none() {
        entry.retire();
    }
    Some(reply)
}

pub(in crate::client) struct Store<'d> {
    pub(in crate::client) records:
        schedule::Runtime<crate::Key, Record<'d>, conn::DataBlock, LANES, Requests>,
    pub(in crate::client) max_message_len: usize,
}

impl<'d> Store<'d> {
    pub(in crate::client) fn insert(
        &mut self,
        stream: crate::Key,
        target: Target,
    ) -> Result<(), exact::Refusal<crate::Key>> {
        let slot = self.records.try_vacant(stream)?;
        slot.insert(Record {
            response: Some(Response {
                target,
                http_status: None,
                grpc: false,
                metadata: metadata::Decoded::new(),
                deframer: message::Deframer::new(self.max_message_len),
                message: None,
            }),
            boundary: Boundary::More,
        });
        Ok(())
    }

    pub(in crate::client) fn responses(&self) -> impl Iterator<Item = &Response<'d>> {
        self.records
            .values()
            .filter_map(|row| row.response.as_ref())
    }

    pub(in crate::client) fn drive(
        &mut self,
        conn: &mut Connection<'d>,
        egress: schedule::Egress,
        input: &mut Assembler<'d>,
        waiters: &table::Table<'d>,
    ) -> Result<schedule::Report, crate::Status> {
        while let Some(wake) = conn.poll_wake() {
            self.records.wake(wake);
        }
        if egress == schedule::Egress::Released {
            self.records.wake_egress();
        }
        let mut report = schedule::Report::default();
        let mut left = self.records.len();
        while left != 0 {
            let Some((mut current, requests)) = self.records.paired_data() else {
                break;
            };
            left -= 1;
            let key = current.key();
            let record = current.get_mut();
            let mut lane = requests.lane();
            let turn = match lane.front_mut() {
                None => Ok(ControlFlow::Continue(true)),
                Some(mut front) => match front.get_mut().turn(conn, key) {
                    Ok(ControlFlow::Continue(true)) => {
                        drop(front.into_payload());
                        Ok(ControlFlow::Continue(lane.is_empty()))
                    }
                    result => result,
                },
            };
            match turn {
                Ok(ControlFlow::Continue(true)) => {
                    if record.response.is_none() && matches!(record.boundary, Boundary::End) {
                        current.discard();
                    } else {
                        current.into_inner().idle();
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
                    lane.clear();
                    let failure = match conn.egress().try_cancel(key, ErrorCode::InternalError) {
                        Ok(()) => {
                            let record = current.into_inner().remove();
                            input
                                .claims
                                .cancel(record.response, waiters, &mut input.fault);
                            crate::Status::from(terminal)
                        }
                        Err(error) => {
                            current.into_inner().idle();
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
        input: &mut Assembler<'d>,
        stream: crate::Key,
        waiters: &table::Table<'d>,
    ) -> Result<(), crate::Status> {
        let (mut entry, requests) = self
            .records
            .paired_entry(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::RequestUnknown))?;
        let record = entry.get_mut();
        if matches!(record.boundary, Boundary::End) {
            if record.response.is_none() {
                let slot = entry.into_inner();
                if slot.lane().is_none() {
                    slot.retire();
                }
            }
            return Ok(());
        }
        let mut lane = requests.lane();
        if let Some(back) = pool::View::from(&lane).back() {
            if let Pending::Message { boundary, .. } = back {
                boundary.set(Boundary::End);
            }
            record.boundary = Boundary::End;
            entry.activate(schedule::Activation::data(None));
            self.drive(conn, schedule::Egress::Unchanged, input, waiters)?;
            return Ok(());
        }
        match Pending::end(conn, stream)? {
            ControlFlow::Continue(_) => {
                record.boundary = Boundary::End;
                if record.response.is_none() {
                    entry.discard();
                }
            }
            ControlFlow::Break(block) => {
                sealed::vacant(&mut lane)?.append(Pending::End);
                record.boundary = Boundary::End;
                entry.activate(schedule::Activation::data(Some(block)));
            }
        }
        Ok(())
    }

    pub(in crate::client) fn send(
        &mut self,
        conn: &mut Connection<'d>,
        input: &mut Assembler<'d>,
        stream: crate::Key,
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
        let pending = self.records.side();
        let queued = pending.available() != pending.capacity();
        let (mut entry, requests) = self
            .records
            .paired_entry(stream)
            .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::RequestUnknown))?;
        let record = entry.get_mut();
        if matches!(record.boundary, Boundary::End) {
            return Err(crate::Status::new(
                crate::Code::Internal,
                Reason::RequestClosed,
            ));
        }
        let (used, wait) = if queued {
            (0, None)
        } else {
            match streams::Writer::try_parts(conn.egress(), stream, &header, &mut body, 0, boundary)
            {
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
        let mut lane = requests.lane();
        sealed::vacant(&mut lane)?.append(Pending::Message {
            header,
            body,
            total,
            pos: used,
            boundary: Cell::new(boundary),
        });
        record.boundary = boundary;
        entry.activate(schedule::Activation::data(wait));
        if queued {
            self.drive(conn, schedule::Egress::Unchanged, input, waiters)?;
        }
        Ok(())
    }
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
        boundary: Cell<Boundary>,
    },
    End,
}

impl Pending {
    fn end<'d>(
        conn: &mut Connection<'d>,
        key: crate::Key,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let mut writer = streams::Writer::new(conn.egress(), key)?;
        let sent = writer.send_parts(&[], &[], Boundary::End, streams::Limit::QUANTUM)?;
        if matches!(sent, ControlFlow::Continue(_)) {
            writer.finish();
        }
        Ok(sent)
    }

    pub(in crate::client::state) fn turn<'d>(
        &mut self,
        conn: &mut Connection<'d>,
        key: crate::Key,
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
                streams::Writer::try_parts(
                    conn.egress(),
                    key,
                    prefix,
                    body,
                    offset,
                    boundary.get(),
                )?
            }
            Self::End => Self::end(conn, key)?,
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
