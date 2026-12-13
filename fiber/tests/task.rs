use dope_fiber::task::storage::fixed::schedule::queue;
use sark_core::{manifold::task::entry::Error, route::Reject};
use sark_fiber::task::Slot;

#[test]
fn rejects_spent_identity() {
    let error = Error::from(Slot(queue::Error::<()>::IdentityExhausted));
    assert_eq!(error.reject(), Reject::Unavailable);
}
