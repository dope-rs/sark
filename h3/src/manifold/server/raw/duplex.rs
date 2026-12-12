use crate::{
    conn::{Refusal, io::sealed},
    frame::ErrorCode,
    manifold::{
        self,
        requests::Error,
        server::{self, lane::Plan, session::retire, task::ingress::head},
    },
};
use dope_quic::stream::Retain;
use o3::{
    buffer::{
        hold::evidence::{Off, On},
        segments, write,
    },
    mem::slot,
};
use sark_core::{
    body::{credit, flow},
    duplex::{
        self, Construct, Session,
        input::{self, Feed, Work},
        machine::{self, After, End, Transaction, Violation},
    },
    life::{
        self, Event, Mode as _,
        session::report::{Report, Scope},
    },
    manifold::stream::Boundary,
    request,
    route::{Project, Schema},
};
use sark_http::{
    field::{self, metadata::section::storage::Bytes},
    owner::{Change, Effect, cause::Acquire},
    payload::response::status::Code,
};
use std::{convert::Infallible, mem, ops::ControlFlow};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Response {
    #[default]
    Pending,
    Sent,
}

pub struct Duplex<'d, D: Session<'d>> {
    pub(in crate::manifold) input: input::State<'d, D, sealed::Buf<'d, true>>,
    response: Response,
}

const _: () = {
    assert!(
        mem::size_of::<input::State<'static, duplex::Never, sealed::Buf<'static, true>>>()
            <= mem::size_of::<sealed::Buf<'static, true>>()
                + mem::size_of::<machine::Machine<'static, duplex::Never>>()
                + 16
    );
};

impl<'d, D: Session<'d>> Duplex<'d, D> {
    pub fn open<
        'a,
        'scope,
        'env,
        R,
        S,
        Q,
        X: Plan<'d, ID>,
        const FAMILY: usize,
        O: credit::Origin,
        const ID: u8,
    >(
        entry: server::raw::Input<'a, 'd, X, O, ID, true>,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        length: Option<usize>,
        boundary: Boundary,
        app: &'env S,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        buffers: &server::raw::Buffers<'d>,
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
        X::App: server::raw::Application<'d, ID, Duplex = D>
            + Construct<R::Session, FAMILY, Output = D>,
    {
        use crate::manifold::server::raw::Entry;
        use segments::Error::Retain;
        let mut selected = entry.vacant();
        if matches!(length, Some(1..)) {
            drop(head);
            return selected.status(Code::BAD_REQUEST, native);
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
                let session = <X::App as Construct<R::Session, FAMILY>>::construct(session);
                let buffer = match sealed::Buf::duplex(&buffers.segments) {
                    Ok(buffer) => buffer,
                    Err(error) => {
                        drop(session);
                        selected.reserve();
                        let error = Error::Segments(Retain(error));
                        native.life.diagnostic(&error);
                        return selected.reject_input(error.code(), native);
                    }
                };
                let mut state = {
                    use input::State;
                    State::open(session, buffer)
                };
                let finished = match boundary {
                    Boundary::More => Ok(()),
                    Boundary::End => state.finish(),
                };
                selected.entry = Entry::Duplex(Self {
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
            Err(error) => selected.status(error.status(), native),
        }
    }

    pub(super) unsafe fn step<'scope, X: Plan<'d, ID>, const ID: u8>(
        mut live: server::raw::Occupied<'_, 'd, X::App, X::Retention, ID>,
        duplex: *mut Self,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        X::App: server::raw::Application<'d, ID, Duplex = D>,
        X::Recv: Retain<'d>,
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
            let mut output = mem::MaybeUninit::uninit();
            let commit = match native
                .h3
                .h3_mut()
                .reply()
                .prepare(
                    target,
                    field::Response::new(Code::OK, ()),
                    slot::Vacant::new(&mut output),
                )
                .map(slot::Occupied::into_inner)
            {
                Ok(head) if X::Mode::RESPONSE_CHARGE => {
                    head.commit::<On>(None, Boundary::More).map(|[charge]| {
                        state.response = Response::Sent;
                        native.life.observe(Event::ResponseCommitted {
                            exchange: flow,
                            body_bytes: 0,
                            charge,
                            linked: Default::default(),
                        });
                    })
                }
                Ok(head) => head
                    .commit::<Off>(None, Boundary::More)
                    .map(|[]| state.response = Response::Sent),
                Err(error) => Err(Refusal::Fatal(error)),
            };
            match commit {
                Ok(()) => {}
                Err(Refusal::Pressure(_)) => {
                    live.queue::<true, false>();
                    return ControlFlow::Continue(());
                }
                Err(Refusal::Fatal(error)) => {
                    live.entry = Entry::Stopped;
                    live.remove::<true>();
                    native.life.protocol(Scope::Exchange(flow), &error);
                    let code = error.code::<false>();
                    return retire::duplex(native, id, Err(code));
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
                let boundary = match emission.end() {
                    End::Open => Boundary::More,
                    End::FinishOutput | End::FinishSession => Boundary::End,
                };
                let reply = native.h3.h3_mut().reply();
                let output = emission.output();
                let write = if output.is_some() {
                    reply
                        .send(target, output, boundary)
                        .map(|charge| {
                            Projection::new(native.life).apply(Effect::new(
                                flow,
                                charge,
                                Change::StagingAcquired(Acquire::StreamChunk),
                            ));
                        })
                        .map_err(|failure| failure.0)
                } else if boundary == Boundary::End {
                    reply.finish(target)
                } else {
                    Ok(())
                };
                match write {
                    Ok(()) => Transaction::Committed {
                        receipt: (),
                        after: emission.commit(),
                    },
                    Err(Refusal::Pressure(_)) => emission.pending(()),
                    Err(Refusal::Fatal(error)) => Transaction::Rejected(emission.reject(error)),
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
            live.idle();
            return ControlFlow::Break(());
        }
        if matches!(resume, Resume::Ready)
            && let Err(error) = native.h3.ingress().resume(native.conn, stream)
        {
            manifold::close_connection_scoped(native.conn, error.code());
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
                live.entry = Entry::Stopped;
                live.remove::<true>();
                native.life.protocol(Scope::Exchange(flow), &error);
                let code = error.code::<false>();
                retire::duplex(native, id, Err(code))
            }
            Transaction::Violation(error) => {
                live.entry = Entry::Stopped;
                live.remove::<true>();
                let code = match error {
                    Violation::OutputAfterFinish | Violation::PrefixPending => ErrorCode::Internal,
                };
                retire::duplex(native, id, Err(code))
            }
            Transaction::Committed {
                after: After::Finished,
                ..
            } => {
                live.entry = Entry::Stopped;
                live.remove::<true>();
                retire::duplex(native, id, Ok(()))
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
