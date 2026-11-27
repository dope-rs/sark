use dope::{
    core::driver::route::Identity,
    manifold::client::{close, session::turns},
};
use dope_fiber::reply::usage;
use o3::buffer::pool;

use crate::{
    capacity,
    exchange::{
        Reuse,
        net::{self, pools::entries},
        reuse,
    },
    protocol,
    protocol::codec::output::Completion,
    session::route::Route,
};

pub(crate) fn publish<'s, 'd, ID: Identity, P, const N: usize>(
    owner: &'s P,
    current: &entries::Bound<'s, 'd, ID, P::Tag, P::State>,
    events: [Option<Result<protocol::response::Event<'d>, protocol::Error>>; N],
    completion: Completion,
    control: Option<sark_http::h1::framing::Control>,
    ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
) where
    P: Route<'d, ID>,
{
    let mut parts = ctx.parts();
    let driver = &mut parts.driver;
    let reuse = &mut *parts.state;
    let owner = &owner.protocol().transport;
    match control.map(|control| reuse.observe(owner.idle_policy, control)) {
        Some(reuse::Decision::Retire) => owner.pool.seal(driver.region_token(), current),
        Some(reuse::Decision::Reuse) | None => {}
    }
    let mut cause = None;
    for event in events.into_iter().flatten() {
        if event.is_err() {
            reuse.reject();
            owner.pool.seal(driver.region_token(), current);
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
        owner.pool.seal(driver.region_token(), current);
        cause = Some(match rejected {
            usage::InsertError::Backpressure { cause, .. } => {
                capacity::Error::ResponseBackpressure(cause)
            }
            usage::InsertError::Capacity { cause, .. } => capacity::Error::ResponseCapacity(cause),
            usage::InsertError::Front { front, .. } => capacity::Error::ResponseFront(front),
        });
        break;
    }
    if cause.is_none() {
        match completion {
            Completion::Pending => return,
            Completion::Complete => {}
        }
    }
    let budget = reuse.finish();
    let retire = matches!(budget, reuse::Budget::Retired);
    if let Some(tag) = owner.pool.complete(driver, current, budget, cause) {
        owner.waiters.wake(tag);
    }
    if retire {
        parts.request(close::Directive::reconnect(close::Reason::Local(
            close::LocalOrigin::ScheduledRotation,
        )));
    }
}
