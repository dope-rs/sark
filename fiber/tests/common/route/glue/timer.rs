use std::time::Duration;

use crate::common::{h1::retained::State, support::Reply};
#[sark_fiber::handler]
pub(crate) async fn wait_twice<'state>(state: &State<'state>, timer: Timer<'_>) -> Reply {
    state.delay(timer, Duration::from_millis(50)).await;
    state.delay(timer, Duration::from_millis(50)).await;
    Reply::ok(b"two slept".to_vec())
}

sark_fiber::define_route! {
    pub Chain<'clock>: State<'clock> => {
        GET "/chain" => async(capacity = 32, body = discarded) wait_twice,
    }
}
