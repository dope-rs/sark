use dope::{
    core::{
        driver,
        driver::route::Identity,
    },
    manifold::client::{
        close,
        session::response,
    },
};
use dope_fiber::reply::usage;
use crate::{capacity, protocol};

use crate::{
    session::{Kind, route::Route},
    protocol::codec::output::Completion,
    exchange::{
        Reuse,
        net::{self, pools::entries},
        reuse,
    },
};

/// Prepared output retaining the connection and owner used by its decoder.
#[doc(hidden)]
#[repr(C)]
pub struct Output<'s, 'd, ID: Identity, P: Kind<'d, ID>>
where
    P::Tag: Copy,
{
    owner: &'s P,
    current: entries::Bound<'s, 'd, ID, P::Tag, P::State>,
    events: [Option<Result<protocol::response::Event<'d>, protocol::Error>>; 2],
    completion: Completion,
    control: Option<sark_http::h1::framing::Control>,
}

impl<'s, 'd, ID: Identity, P: Kind<'d, ID>> Output<'s, 'd, ID, P>
where
    P::Tag: Copy,
{
    pub(crate) fn new(
        owner: &'s P,
        current: entries::Bound<'s, 'd, ID, P::Tag, P::State>,
        events: [Option<Result<protocol::response::Event<'d>, protocol::Error>>; 2],
        completion: Completion,
        control: Option<sark_http::h1::framing::Control>,
    ) -> Self {
        Self {
            owner,
            current,
            events,
            completion,
            control,
        }
    }

    pub(crate) fn publish(
        prepared: response::Committed<Self>,
        driver: &mut driver::Context<'_, 'd>,
        reuse: &mut Reuse,
    ) -> Option<close::Directive>
    where
        P: Route<'d, ID>,
    {
        let Self {
            owner,
            current,
            events,
            completion,
            control,
        } = prepared.into_inner();
        let owner = &owner.protocol().transport;
        match control.map(|control| reuse.observe(owner.idle_policy, control)) {
            Some(reuse::Decision::Retire) => owner.pool.seal(driver.region_token(), &current),
            Some(reuse::Decision::Reuse) | None => {}
        }
        let mut cause = None;
        for event in events.into_iter().flatten() {
            if event.is_err() {
                reuse.reject();
                owner.pool.seal(driver.region_token(), &current);
            }
            let outcome = net::Outcome::from_result(event);
            let Err(rejected) = owner
                .pool
                .lane(current.position())
                .select(driver.region_token())
                .try_push(outcome)
            else {
                continue;
            };
            reuse.reject();
            owner.pool.seal(driver.region_token(), &current);
            cause = Some(match rejected {
                usage::InsertError::Backpressure { cause, .. } => {
                    capacity::Error::ResponseBackpressure(cause)
                }
                usage::InsertError::Capacity { cause, .. } => {
                    capacity::Error::ResponseCapacity(cause)
                }
                usage::InsertError::Front { front, .. } => capacity::Error::ResponseFront(front),
            });
            break;
        }
        if cause.is_none() {
            match completion {
                Completion::Pending => return None,
                Completion::Complete => {}
            }
        }
        let budget = reuse.finish();
        let retire = matches!(budget, reuse::Budget::Retired);
        if let Some(tag) = owner.pool.complete(driver, &current, budget, cause) {
            owner.waiters.wake(tag);
        }
        retire.then_some(close::Directive::reconnect(close::Reason::Local(
            close::LocalOrigin::ScheduledRotation,
        )))
    }
}

