use crate::{
    conn::io::ingress,
    frame::ErrorCode,
    manifold::{
        self,
        requests::Error,
        server::{self, deadline, failure, session::retire, task::ingress::head},
    },
};
use dope_quic::{
    conn::id,
    stream::{Recv, Retain, release},
    wire::stream,
};
use o3::buffer::{resident, segments, storage, write};
use sark_core::{
    body::{credit, flow},
    duplex::{
        self, Construct, Session,
        input::{self, Feed, Work},
        machine::{self, After, End, Transaction, Violation},
    },
    life::{self, Event},
    manifold::stream::Boundary,
    request,
    route::{Project, Schema},
};
use sark_http::{
    field::metadata::section::storage::Bytes,
    owner::{Change, Effect, cause::Acquire},
    payload::response::status::Code,
};
use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Response {
    #[default]
    Pending,
    Sent,
}

pub struct Duplex<'d, D: Session<'d>> {
    pub(in crate::manifold) input: input::State<'d, D, ingress::raw::Buf<'d, true>>,
    response: Response,
}

const _: () = {
    assert!(
        mem::size_of::<input::State<'static, duplex::Never, ingress::raw::Buf<'static, true>>>()
            <= mem::size_of::<ingress::raw::Buf<'static, true>>()
                + mem::size_of::<machine::Machine<'static, duplex::Never>>()
                + 16
    );
};

impl<'d, X: Session<'d>> Duplex<'d, X> {
    pub fn open<
        'a,
        'scope,
        'env,
        R,
        S,
        Q,
        L,
        D,
        B,
        const FAMILY: usize,
        A: server::raw::Application<'d, ID>,
        M: release::Mode,
        O: credit::Origin,
        const ID: u8,
    >(
        bound: server::raw::Input<'a, 'd, A, M, O, ID>,
        vacant: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        length: Option<usize>,
        boundary: Boundary,
        app: &'env S,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        segments: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) where
        'd: 'env,
        R: duplex::Route<'env, S, Request = Q>,
        R::Session: Session<'d>,
        Q: Schema
            + for<'value, 'frame> Project<
                'd,
                &'value mut <<Q as Schema>::Body as flow::raw::Buffer<'d>>::Ready<'frame>,
                Infallible,
            >,
        Q::Body: flow::raw::Buffer<'d>,
        A: server::raw::Application<'d, ID, Duplex = X> + Construct<R::Session, FAMILY, Output = X>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: deadline::State<'d>,
        B: Recv,
    {
        use crate::manifold::server::raw::Entry;
        use segments::Error::Retain;
        if matches!(length, Some(1..)) {
            drop(head);
            return bound
                .vacant(vacant.into_vacant())
                .status(Code::BAD_REQUEST, native);
        }
        let session = {
            let view = <Q::Head as request::Projection<Q>>::borrow(&head);
            let origin = [];
            let mut input: <Q::Body as flow::raw::Buffer<'d>>::Ready<'_> =
                <Q::Body as flow::raw::Buffer<'d>>::empty_at(&origin);
            match <Q as Project<
                'd,
                &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                Infallible,
            >>::try_view::<&[u8]>(&view, &mut input)
            {
                Ok(view) => Ok(R::open::<
                    &[u8],
                    &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                    Infallible,
                >(view, app)),
                Err(error) => Err(<Q as Project<
                    'd,
                    &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                    Infallible,
                >>::reject(error)),
            }
        };
        drop(head);
        match session {
            Ok(session) => {
                let session = <A as Construct<R::Session, FAMILY>>::construct(session);
                let buffer = match segments.try_hold() {
                    Ok(buffer) => buffer,
                    Err(error) => {
                        drop(session);
                        let mut selected = bound.vacant(vacant.into_vacant());
                        selected.reserve();
                        let error = Error::Segments(Retain(error));
                        native.life.diagnostic(&error);
                        return selected.reject_input(error.code(), native);
                    }
                };
                let mut state = {
                    use input::State;
                    // SAFETY: Book owns a separate header from the connection parser supplying DATA.
                    State::open(session, unsafe { ingress::raw::Buf::duplex(buffer) })
                };
                let finished = match boundary {
                    Boundary::More => Ok(()),
                    Boundary::End => state.finish(),
                };
                let mut selected = bound.vacant(vacant.into_vacant());
                selected.entry.get_mut().entry = Entry::Duplex(Self {
                    input: state,
                    response: Response::Pending,
                });
                selected.queue::<false, false>();
                match finished {
                    Ok(()) => {}
                    Err(error) => {
                        let error = Error::Duplex(error);
                        native.life.diagnostic(&error);
                        selected.reject_input(error.code(), native);
                    }
                }
            }
            Err(error) => bound
                .vacant(vacant.into_vacant())
                .status(error.status(), native),
        }
    }

    pub(super) unsafe fn step<'scope, A, O, E, B, const ID: u8>(
        mut live: server::raw::Occupied<'_, 'd, A, O::Retention, ID>,
        duplex: *mut Self,
        native: &mut head::Head<'_, 'scope, 'd, A, O, E, B, ID>,
    ) -> ControlFlow<()>
    where
        A: server::raw::Application<'d, ID, Duplex = X>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        E: deadline::State<'d>,
        B: Retain<'d>,
    {
        use crate::conn::io::Resume;
        use crate::manifold::server::raw::Entry;
        use life::exchange::Id;
        use sark_core::life::owners::Projection;

        let id = live.id();
        let stream = id.stream_id();
        let target = id.target();
        let flow = Id::new(native.handle, stream);
        let state = unsafe { &mut *duplex };
        if matches!(state.response, Response::Pending) {
            let commit = match native.h3.h3_mut().reply().prepare(target, {
                use sark_http::field;
                field::Response::new(Code::OK, ())
            }) {
                Ok(head) => head.commit(None, Boundary::More),
                Err(error) => Err(error),
            };
            match commit {
                Ok(charge) => {
                    state.response = Response::Sent;
                    native.life.observe(Event::ResponseCommitted {
                        exchange: flow,
                        body_bytes: 0,
                        charge,
                        linked: Default::default(),
                    });
                }
                Err(error) if native.h3.h3().queues.is_pressure(&error) => {
                    drop(error);
                    live.queue::<true, false>();
                    return ControlFlow::Continue(());
                }
                Err(error) => {
                    live.entry.get_mut().entry = Entry::Stopped;
                    live.remove();
                    use failure::Event;
                    native.life.failure(Event::Response {
                        conn: native.handle,
                        stream,
                        error: &error,
                    });
                    let code = error.code::<false>();
                    drop(error);
                    return retire::duplex(
                        Err(code),
                        native.h3,
                        native.deadline,
                        native.life,
                        native.conn,
                        native.handle,
                        native.now,
                        id,
                    );
                }
            }
        }

        let mut bytes = [];
        let mut output = write::raw::Slice::new(&mut bytes);
        let (prepared, feed) = state.input.prepare(output.stage(), &mut Vec::new());
        let step = match prepared {
            Ok(None) => Transaction::Idle,
            Err(error) => Transaction::Violation(error),
            Ok(Some(mut emission)) => {
                let end = emission.end();
                if emission.output().is_none() {
                    match end {
                        End::Open => Transaction::Committed {
                            receipt: (),
                            after: emission.commit(),
                        },
                        End::FinishOutput | End::FinishSession => {
                            match native.h3.h3_mut().reply().finish(target) {
                                Ok(charge) => {
                                    Projection::new(native.life).apply(Effect::new(
                                        flow,
                                        charge,
                                        Change::StagingAcquired(Acquire::StreamChunk),
                                    ));
                                    Transaction::Committed {
                                        receipt: (),
                                        after: emission.commit(),
                                    }
                                }
                                Err(error) if native.h3.h3().queues.is_pressure(&error) => {
                                    emission.pending(())
                                }
                                Err(error) => Transaction::Rejected(emission.reject(error)),
                            }
                        }
                    }
                } else {
                    let boundary = match end {
                        End::Open => Boundary::More,
                        End::FinishOutput | End::FinishSession => Boundary::End,
                    };
                    let write =
                        native
                            .h3
                            .h3_mut()
                            .reply()
                            .send(target, emission.output(), boundary);
                    match write {
                        Ok(charge) => {
                            Projection::new(native.life).apply(Effect::new(
                                flow,
                                charge,
                                Change::StagingAcquired(Acquire::StreamChunk),
                            ));
                            Transaction::Committed {
                                receipt: (),
                                after: emission.commit(),
                            }
                        }
                        Err((error, _)) => {
                            if native.h3.h3().queues.is_pressure(&error) {
                                emission.pending(())
                            } else {
                                Transaction::Rejected(emission.reject(error))
                            }
                        }
                    }
                }
            }
        };
        let resume = match (&step, &feed) {
            (
                Transaction::Pending { .. }
                | Transaction::Committed {
                    after: After::Idle | After::Turn,
                    ..
                },
                Feed::Consumed(_),
            ) => Resume::Ready,
            _ => Resume::Idle,
        };
        if let Feed::Consumed(bytes) = feed
            && let Err(error) = native.h3.ingress().release(native.conn, stream, bytes)
        {
            manifold::close_connection_scoped(native.conn, error.code());
            drop(error);
            drop(step);
            live.idle();
            return ControlFlow::Break(());
        }
        if matches!(resume, Resume::Ready)
            && let Err(error) = native.h3.ingress().resume(native.conn, stream)
        {
            manifold::close_connection_scoped(native.conn, error.code());
            drop(error);
            drop(step);
            live.idle();
            return ControlFlow::Break(());
        }
        match step {
            Transaction::Idle => {
                match state.input.work() {
                    Work::Idle => live.idle(),
                    Work::Ready => live.queue::<false, true>(),
                }
                ControlFlow::Break(())
            }
            Transaction::Pending { .. } => {
                live.queue::<true, false>();
                ControlFlow::Continue(())
            }
            Transaction::Rejected(error) => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                use failure::Event;
                native.life.failure(Event::Response {
                    conn: native.handle,
                    stream,
                    error: &error,
                });
                let code = error.code::<false>();
                drop(error);
                retire::duplex(
                    Err(code),
                    native.h3,
                    native.deadline,
                    native.life,
                    native.conn,
                    native.handle,
                    native.now,
                    id,
                )
            }
            Transaction::Violation(error) => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                let code = match error {
                    Violation::OutputAfterFinish | Violation::PrefixPending => ErrorCode::Internal,
                };
                retire::duplex(
                    Err(code),
                    native.h3,
                    native.deadline,
                    native.life,
                    native.conn,
                    native.handle,
                    native.now,
                    id,
                )
            }
            Transaction::Committed {
                after: After::Finished,
                ..
            } => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                retire::duplex(
                    Ok(()),
                    native.h3,
                    native.deadline,
                    native.life,
                    native.conn,
                    native.handle,
                    native.now,
                    id,
                )
            }
            Transaction::Committed {
                after: After::Turn, ..
            } => {
                live.queue::<false, true>();
                ControlFlow::Continue(())
            }
            Transaction::Committed {
                after: After::Idle, ..
            } => {
                match state.input.work() {
                    Work::Idle => live.idle(),
                    Work::Ready => live.queue::<false, true>(),
                }
                ControlFlow::Continue(())
            }
        }
    }
}
