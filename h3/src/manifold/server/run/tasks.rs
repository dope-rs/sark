use crate::{
    frame::ErrorCode,
    manifold::{
        requests,
        server::{
            Handle,
            lane::Plan,
            task::ingress::{self, head},
        },
    },
};
use dope::core::driver::schedule::ready::{self, node::owner::Owner};
use dope_quic::conn::id;
use o3::mem::slot;
use sark_core::{
    body::{admit, credit, flow},
    life::{Event, Mode as _, Outcome, exchange::Id},
    manifold::{
        Invoke, Route,
        deadline::timeline::Transition,
        task::{
            Available, Body, Quota, StreamSlot,
            entry::{Error, Install as _, Record, Scope},
        },
    },
    route::{Reject, Schema, fault},
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

pub struct Tasks<'slot, 'd, P, Case, const N: usize> {
    pub scope: P,
    pub quota: [&'slot mut u32; N],
    pub parent: ready::Target<'d>,
    pub tag: Case,
}

struct Streams<'slot, 'd, P, Case, const ID: u8, const N: usize> {
    tasks: Tasks<'slot, 'd, P, Case, N>,
    target: Handle<'d, ID>,
}

impl<'slot, 'd, P, Case, S, const ID: u8, const N: usize> StreamSlot<S>
    for Streams<'slot, 'd, P, Case, ID, N>
where
    P: Scope<'d, Target = Handle<'d, ID>>,
    P::Value: From<Body<Case, S>>,
{
    type Owner = Result<
        Option<super::Installed<'slot, P::Task, <P::Record as Record<true>>::Attached, N>>,
        Reject,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let Some(source) = source else {
            return Ok(None);
        };
        let (permit, quota, tag) = self.tasks.try_admit(self.target.connection())?;
        let (id, state) = permit.install(
            P::Value::from(Body {
                tag,
                stream: source,
            }),
            self.target,
        );
        Ok(Some((id, state.idle(), quota.charge())))
    }
}

impl<'slot, 'd, P, Case, const N: usize> Tasks<'slot, 'd, P, Case, N> {
    pub(super) fn try_admit<const ID: u8>(
        self,
        conn: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(P::Permit, Available<'slot, N>, Case), Reject>
    where
        P: Scope<'d, Target = Handle<'d, ID>>,
    {
        let quota = Quota::available(self.quota).ok_or(Reject::Unavailable)?;
        let permit = self
            .scope
            .into_admit(Owner::from(conn), self.parent)
            .map_err(Error::reject)?;
        Ok((permit, quota, self.tag))
    }

    pub fn open<'a, 'scope, R, S, Q, X: Plan<'d, ID>, O: credit::Origin, const ID: u8>(
        self,
        mut bound: super::Input<'a, 'd, X, O, ID>,
        input: credit::Loan<super::Buffered<'d, Q, admit::Buffered>, O>,
        app: &S,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        P: Scope<'d, Target = Handle<'d, ID>>,
        P::Value: From<Body<Case, R::Stream<'d>>>,
        X::App: super::Application<'d, ID, Queued = P::Value, Task = P::Task>,
        Q: Schema,
        Q::Body: flow::Buffer<'d>,
    {
        let id = bound.id();
        let storage = Streams {
            tasks: self,
            target: Handle::from_request(native.handle, id),
        };
        let ((), head, body) = input.into_parts();
        let body = {
            let mut evidence = native.evidence(id);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        bound
            .live
            .row
            .transition(Transition::ResponseReady, native.now);
        let response = native.dispatch::<R, S, Q, _, { u8::MAX }>(
            id,
            bound.method(),
            (head, body),
            app,
            storage,
            slot::Vacant::new(&mut output),
        );
        let (code, outcome) = match response {
            Ok((reply, stored)) => match stored {
                Ok(Some(stored)) => {
                    let flow = Id::new(native.handle, id.stream_id());
                    native.life.observe(Event::TaskAdmitted(flow));
                    native.life.observe(Event::TaskPollReady(flow));
                    let cancel = ingress::cancelled(native, id);
                    if !matches!(cancel, Ok(false)) {
                        let (task, entry, quota) = stored;
                        quota.release(entry.vacate());
                        drop(task);
                        head::discard(native, id, reply);
                        let _ = bound.live.finish(
                            native,
                            id,
                            false,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                        return ControlFlow::Break(());
                    }
                    let _ = bound.live.stream(id, reply, stored, native);
                    return ControlFlow::Break(());
                }
                Ok(None) => {
                    let _ = bound.live.publish(id, reply, false, native);
                    return ControlFlow::Break(());
                }
                Err(error) => {
                    head::discard(native, id, reply);
                    let codes = fault::Codes {
                        refused: ErrorCode::ExcessiveLoad,
                        ..ErrorCode::CODES
                    };
                    (codes.reject(error), Outcome::Cancelled)
                }
            },
            Err(ref failure) => head::abort(native, id, failure),
        };
        bound.live.remove();
        head::Retirement::Removed { discard: false }.reset(native, id, code, outcome);
        ControlFlow::Break(())
    }
}
