use crate::{
    conn::{Refusal, io::sealed},
    frame::ErrorCode,
    manifold::{
        self,
        requests::{self, Error},
        server::{lane::Plan, run::Entry, session::retire, task::ingress::head},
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
    http::{
        field::{self, metadata::section::storage::Bytes},
        payload::response::status::Code,
    },
    life::{
        self, Event, Mode as _,
        session::report::{Report, Scope},
    },
    manifold::{
        duplex::{
            self, Construct, Session,
            input::{self, Feed, Work},
            machine::{self, After, End, Transaction, Violation},
        },
        stream::Boundary,
    },
    request,
    route::{Project, Schema},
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
        entry: super::Input<'a, 'd, X, O, ID, true>,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        length: Option<usize>,
        boundary: Boundary,
        app: &'env S,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        buffers: &super::Buffers<'d>,
    ) where
        'd: 'env,
        R: duplex::Route<'env, S, Request = Q>,
        R::Session: Session<'d>,
        Q: Schema
            + for<'value, 'frame> Project<
                'd,
                &'value mut <<Q as Schema>::Body as flow::Buffer<'d>>::Ready<'frame>,
                Infallible,
            >,
        X::App: super::Application<'d, ID, Duplex = D> + Construct<R::Session, FAMILY, Output = D>,
    {
        use segments::Error::Retain;
        let mut selected = entry.vacant();
        if matches!(length, Some(1..)) {
            drop(head);
            return selected.status(Code::BAD_REQUEST, native);
        }
        let session = R::try_empty(&head, app);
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

    pub(super) fn step<X: Plan<'d, ID>, const ID: u8>(
        &mut self,
        id: requests::Id,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> Action
    where
        X::App: super::Application<'d, ID, Duplex = D>,
        X::Recv: Retain<'d>,
    {
        use crate::conn::io::Resume;
        use life::exchange::Id;

        let stream = id.stream_id();
        let target = id.target();
        let flow = Id::new(native.handle, stream);
        if matches!(self.response, Response::Pending) {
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
                        self.response = Response::Sent;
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
                    .map(|[]| self.response = Response::Sent),
                Err(error) => Err(Refusal::Fatal(error)),
            };
            match commit {
                Ok(()) => {}
                Err(Refusal::Pressure(_)) => return Action::Wait,
                Err(Refusal::Fatal(error)) => return Action::Rejected(error),
            }
        }

        let mut bytes = [];
        let mut output = write::raw::Slice::new(&mut bytes);
        let (prepared, feed) = self.input.prepare(output.stage(), &mut Vec::new());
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
                        .map(|charge| native.life.staging(flow, charge))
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
            return Action::Schedule(Work::Idle, ControlFlow::Break(()));
        }
        if matches!(resume, Resume::Ready)
            && let Err(error) = native.h3.ingress().resume(native.conn, stream)
        {
            manifold::close_connection_scoped(native.conn, error.code());
            return Action::Schedule(Work::Idle, ControlFlow::Break(()));
        }
        match step {
            Transaction::Idle => Action::Schedule(self.input.work(), ControlFlow::Break(())),
            Transaction::Pending { .. } => Action::Wait,
            Transaction::Rejected(error) => Action::Rejected(error),
            Transaction::Violation(Violation::OutputAfterFinish | Violation::PrefixPending) => {
                Action::Finish(Err(ErrorCode::Internal))
            }
            Transaction::Committed { after, .. } => match after {
                After::Finished => Action::Finish(Ok(())),
                After::Turn => Action::Schedule(Work::Ready, ControlFlow::Continue(())),
                After::Idle => Action::Schedule(self.input.work(), ControlFlow::Continue(())),
            },
        }
    }
}

pub(super) enum Action {
    Wait,
    Schedule(Work, ControlFlow<()>),
    Rejected(crate::conn::Error),
    Finish(Result<(), ErrorCode>),
}

impl Action {
    pub(super) fn apply<'d, X: Plan<'d, ID>, const ID: u8, O: credit::Origin>(
        self,
        mut live: super::Occupied<'_, 'd, X::App, X::Retention, ID, O, X::Timers>,
        id: requests::Id,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<()>
    where
        X::Recv: Retain<'d>,
    {
        use life::exchange::Id;

        match self {
            Self::Wait => {
                live.queue::<true, false>();
                ControlFlow::Continue(())
            }
            Self::Schedule(work, flow) => {
                match work {
                    Work::Idle => live.idle(),
                    Work::Ready => live.queue::<false, true>(),
                }
                flow
            }
            Self::Rejected(error) => {
                live.entry = Entry::Stopped;
                live.remove();
                let flow = Id::new(native.handle, id.stream_id());
                native.life.protocol(Scope::Exchange(flow), &error);
                retire::duplex(native, id, Err(error.code::<false>()))
            }
            Self::Finish(result) => {
                live.entry = Entry::Stopped;
                live.remove();
                retire::duplex(native, id, result)
            }
        }
    }
}
