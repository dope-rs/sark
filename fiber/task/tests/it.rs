use dope_fiber::task::storage::fixed::schedule::queue;
use sark_core::route::Reject;
use sark_task::Denial as _;

#[test]
fn rejects_spent_identity() {
    let error = queue::Error::<()>::IdentityExhausted;
    assert_eq!(error.reject(), Reject::Unavailable);
}
