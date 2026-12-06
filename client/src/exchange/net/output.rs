use dope::{
    core::driver::{self, route::Identity},
    manifold::client::close,
};
use dope_fiber::reply::{self, usage};
use sark_http::h1::framing;

use crate::{
    capacity,
    config::report,
    exchange::{
        Reuse,
        net::{self, pools},
        reuse,
    },
    protocol::{self, codec::output::Completion, response::Event},
};

impl<'d, ID: Identity, Tag: net::PoolTag<'d, ID>, E, F: report::raw::Policy<E>>
    net::Transport<'d, ID, Tag, E, F>
{
    pub(crate) fn observe_head(
        &self,
        current: &pools::Bound<'_, 'd, ID, Tag, E, F>,
        reuse: &mut Reuse,
        control: Option<framing::Control>,
    ) {
        if let Some(control) = control
            && !reuse.keep_alive(self.idle_policy, control)
        {
            current.seal();
        }
    }

    pub(crate) fn publish<const N: usize>(
        &self,
        current: &pools::Bound<'_, 'd, ID, Tag, E, F>,
        events: [Option<Result<Event<'d>, protocol::Error>>; N],
        status: Completion,
        reuse: &mut Reuse,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let mut cause = None;
        for event in events.into_iter().flatten() {
            if event.is_err() {
                reuse.reject();
                current.seal();
            }
            let outcome = net::Outcome::from_result(event);
            let Err(rejected) =
                reply::raw::Push::new(current.lane(), driver.region_token()).try_push(outcome)
            else {
                continue;
            };
            reuse.reject();
            current.seal();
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
            match status {
                Completion::Pending => return,
                Completion::Complete => {}
            }
        }
        let budget = reuse.finish();
        let retire = matches!(budget, reuse::Budget::Retired);
        if let Some(tag) = current.complete(driver, budget, cause) {
            self.waiters.wake(tag);
        }
        if retire {
            close.request(close::Directive::reconnect(close::Reason::Local(
                close::LocalOrigin::ScheduledRotation,
            )));
        }
    }
}
