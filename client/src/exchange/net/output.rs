use dope::{
    core::driver::{self, route::Identity},
    manifold::client::close,
};
use dope_fiber::reply::{self, usage};

use crate::{
    capacity,
    exchange::{
        Reuse,
        net::{self, pools},
        reuse,
    },
    protocol,
    protocol::codec::output::Completion,
    session::route::Route,
};

pub(crate) fn publish<'s, 'd, ID: Identity, P, const N: usize>(
    owner: &'s P,
    current: &pools::Bound<'s, 'd, ID, P::Tag, P::Error, P::Failure>,
    events: [Option<Result<protocol::response::Event<'d>, protocol::Error>>; N],
    completion: Completion,
    control: Option<sark_http::h1::framing::Control>,
    reuse: &mut Reuse,
    close: &impl close::Request,
    driver: &mut driver::Local<'d>,
) where
    P: Route<'s, 'd, ID>,
{
    let owner = &owner.protocol().transport;
    match control.map(|control| reuse.observe(owner.idle_policy, control)) {
        Some(reuse::Decision::Retire) => current.seal(driver.region_token()),
        Some(reuse::Decision::Reuse) | None => {}
    }
    let mut cause = None;
    for event in events.into_iter().flatten() {
        if event.is_err() {
            reuse.reject();
            current.seal(driver.region_token());
        }
        let outcome = net::Outcome::from_result(event);
        let Err(rejected) =
            reply::raw::Push::new(current.lane(), driver.region_token())
                .try_push(outcome)
        else {
            continue;
        };
        reuse.reject();
        current.seal(driver.region_token());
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
    if let Some(tag) = current.complete(driver, budget, cause) {
        owner.waiters.wake(tag);
    }
    if retire {
        close.request(close::Directive::reconnect(close::Reason::Local(
            close::LocalOrigin::ScheduledRotation,
        )));
    }
}
