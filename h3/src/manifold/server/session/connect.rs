use conn::scope;
use dope::core::driver::schedule::clock;
use dope_quic::{conn, conn::id, errors::Code, stream, wire::stream::Id};
use requests::duplex;
use sark_core::{
    duplex::{input, machine},
    life::{self, exchange, owners::Projection},
    manifold::stream::Boundary,
};
use sark_http::{
    field::Response,
    owner::{self, cause},
    payload::response::status,
};

use crate::{
    conn::io::Resume,
    frame, manifold,
    manifold::{
        owners, requests,
        server::{self, deadline::state::State, failure, rotation, session::finish},
    },
};

pub(in crate::manifold::server) enum Done {
    Idle,
    Flush,
    Reject {
        id: requests::Id,
        error: crate::conn::Error,
    },
    Violation {
        id: requests::Id,
        error: machine::Violation,
    },
    Complete {
        id: requests::Id,
    },
    Closed,
}

pub(in crate::manifold::server) fn poll<'d, D, P, const ID: u8, O, R, const RECONCILE: bool>(
    work: duplex::work::Work<'_, 'd, D>,
    h3: &mut manifold::Session<'d, P>,
    sink: &mut O,
    quic: &mut scope::Access<'_, 'd, ID, R, RECONCILE>,
    handle: id::Handle<id::Driver<'d>, ID>,
) -> duplex::Next<Done>
where
    D: sark_core::duplex::Session<'d>,
    P: sark_http::field::metadata::section::rules::Policy,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    R: stream::Retain<'d>,
{
    let id = work.id();
    let stream = work.stream_id();
    let target = work.target();
    let flow = exchange::Id::new(handle, stream);

    if matches!(*work.response, duplex::Response::Pending) {
        let prep = h3
            .h3_mut()
            .reply()
            .prepare(target, Response::new(status::Code::OK, []));
        let commit = prep.and_then(|head| head.commit(None, Boundary::More));
        match commit {
            Ok(charge) => {
                *work.response = duplex::Response::Sent;
                sink.observe(life::Event::ResponseCommitted {
                    exchange: flow,
                    body_bytes: 0,
                    charge,
                    linked: Default::default(),
                });
            }
            Err(error) if h3.h3().queues.is_pressure(&error) => {
                return duplex::Next::Blocked(Done::Flush);
            }
            Err(error) => {
                return duplex::Next::Finished(Done::Reject { id, error });
            }
        }
    }

    let mut bytes = [];
    let mut output = o3::buffer::write::Slice::new(&mut bytes);
    let (prepared, feed) = work.input.prepare(output.stage(), &mut Vec::new());
    let step = match prepared {
        Ok(None) => machine::Transaction::Idle,
        Err(error) => machine::Transaction::Violation(error),
        Ok(Some(emit)) => {
            let (payload, end) = emit.into_parts();
            match payload {
                machine::Payload::Present { output, permit } => {
                    let boundary = match end {
                        machine::End::Open => Boundary::More,
                        machine::End::FinishOutput | machine::End::FinishSession => Boundary::End,
                    };
                    let write = h3.h3_mut().reply().send(target, output, boundary);
                    match write {
                        Ok(charge) => {
                            Projection::new(sink).apply(owner::Effect::new(
                                flow,
                                charge,
                                owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                            ));
                            machine::Transaction::Committed {
                                receipt: (),
                                after: permit.commit(),
                            }
                        }
                        Err((error, rest)) => {
                            if h3.h3().queues.is_pressure(&error) {
                                permit.pending(rest, ())
                            } else {
                                machine::Transaction::Rejected(permit.returned(error, rest))
                            }
                        }
                    }
                }
                machine::Payload::Vacant(permit) => match end {
                    machine::End::Open => machine::Transaction::Committed {
                        receipt: (),
                        after: permit.commit(),
                    },
                    machine::End::FinishOutput | machine::End::FinishSession => {
                        match h3.h3_mut().reply().finish(target) {
                            Ok(charge) => {
                                Projection::new(sink).apply(owner::Effect::new(
                                    flow,
                                    charge,
                                    owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                                ));
                                machine::Transaction::Committed {
                                    receipt: (),
                                    after: permit.commit(),
                                }
                            }
                            Err(error) if h3.h3().queues.is_pressure(&error) => permit.blocked(()),
                            Err(error) => machine::Transaction::Rejected(permit.reject(error)),
                        }
                    }
                },
            }
        }
    };
    let resume = match (&step, &feed) {
        (
            machine::Transaction::Pending { .. }
            | machine::Transaction::Committed {
                after: machine::After::Idle | machine::After::Turn,
                ..
            },
            input::Feed::Consumed(_),
        ) => Resume::Ready,
        (
            machine::Transaction::Idle
            | machine::Transaction::Committed { .. }
            | machine::Transaction::Rejected(_)
            | machine::Transaction::Violation(_)
            | machine::Transaction::Pending { .. },
            input::Feed::Idle | input::Feed::Consumed(_),
        ) => Resume::Idle,
    };
    match feed {
        input::Feed::Consumed(bytes) => {
            if let Err(error) = h3.ingress().release(quic, stream, bytes) {
                manifold::close_connection_scoped(quic, error.code());
                return duplex::Next::Idle(Done::Closed);
            }
        }
        input::Feed::Idle => {}
    }
    match resume {
        Resume::Ready => {
            if let Err(error) = h3.ingress().resume(quic, stream) {
                manifold::close_connection_scoped(quic, error.code());
                return duplex::Next::Idle(Done::Closed);
            }
        }
        Resume::Idle => {}
    }
    match step {
        machine::Transaction::Idle => match work.input.work() {
            input::Work::Idle => duplex::Next::Idle(Done::Idle),
            input::Work::Ready => duplex::Next::Ready(Done::Idle),
        },
        machine::Transaction::Pending { .. } => duplex::Next::Blocked(Done::Flush),
        machine::Transaction::Rejected(error) => duplex::Next::Finished(Done::Reject { id, error }),
        machine::Transaction::Violation(error) => {
            duplex::Next::Finished(Done::Violation { id, error })
        }
        machine::Transaction::Committed {
            after: machine::After::Finished,
            ..
        } => duplex::Next::Finished(Done::Complete { id }),
        machine::Transaction::Committed {
            after: machine::After::Turn,
            ..
        } => duplex::Next::Ready(Done::Flush),
        machine::Transaction::Committed {
            after: machine::After::Idle,
            ..
        } => match work.input.work() {
            input::Work::Idle => duplex::Next::Idle(Done::Flush),
            input::Work::Ready => duplex::Next::Ready(Done::Flush),
        },
    }
}

pub(in crate::manifold::server) fn finish<'d, A, L, E, const ID: u8, O, R, const RECONCILE: bool>(
    done: Done,
    state: &mut server::Session<'d, A, ID, L, E, O::Retention>,
    sink: &mut O,
    quic: &mut scope::Access<'_, 'd, ID, R, RECONCILE>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
) where
    A: server::Application<'d, ID>,
    L: rotation::Policy<'d>,
    E: State<'d>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    R: stream::Retain<'d>,
{
    let (id, finish) = match done {
        Done::Idle | Done::Closed => return,
        Done::Flush => {
            state.flush_h3(sink, quic, handle);
            return;
        }
        Done::Reject { id, error } => {
            sink.failure(failure::Event::Response {
                conn: handle,
                stream: id.stream_id(),
                error: &error,
            });
            (id, Err(error.error_code()))
        }
        Done::Violation { id, error } => {
            let code = match error {
                machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending => {
                    frame::ErrorCode::Internal
                }
            };
            (id, Err(code))
        }
        Done::Complete { id } => (id, Ok(())),
    };
    let stream = id.stream_id();
    let closed = (|| -> Result<(), manifold::Error> {
        state.h3.ingress().reject(quic, stream)?;
        let resident = state.h3.bind(quic, id.local())?;
        if finish.is_ok() && quic.streams().try_recv_eof(resident)? {
            return Ok(());
        }
        let code = match finish {
            Ok(()) => frame::ErrorCode::RequestCancelled,
            Err(code) => code,
        };
        let app = Code::from_u16(code.wire_code());
        quic.streams().try_stop(resident, app)?;
        if finish.is_err() {
            owners::Projection::new(sink, handle).reset_bound(quic, resident, code);
        }
        Ok(())
    })();
    let outcome = if finish.is_ok() {
        life::Outcome::Completed
    } else {
        life::Outcome::Rejected
    };
    let retired = finish::removed(&mut state.h3, &mut state.deadline, now, quic, id, false);
    exchange::Id::new(handle, stream).retire(sink, outcome);
    if let Err(error) = closed {
        manifold::close_connection_scoped(quic, error.code());
    }
    if let Err(error) = retired {
        manifold::close_connection_scoped(quic, error.code());
    }
    if finish.is_ok() && !quic.view().lifecycle().is_closing() {
        state.flush_h3(sink, quic, handle);
    }
}
