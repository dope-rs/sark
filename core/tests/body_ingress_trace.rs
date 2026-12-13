pub mod common;

use common::{Ingress, Released, Trace};
use o3::buffer::{pool, storage::NonEmpty};
use sark_core::body::credit::{self, Account};
use std::mem;

#[test]
fn constructs_by_policy() {
    let disabled = credit::Disabled::new();
    assert_eq!(mem::size_of_val(&disabled), 0);
    let mut trace = Trace::default();
    credit::Mutation::Head.record(&mut trace);
    credit::Amount::default().reserved(&mut trace);
    credit::Amount::default().released(&mut trace, credit::Disposition::Discarded);
    credit::Mutation::BuildReady.record(&mut trace);
    assert!(trace.changes == [credit::Mutation::Head, credit::Mutation::BuildReady]);
}

#[test]
fn release_follows_drop() {
    Account::new().scope(|mut ledger| {
        let pool = pool::Pool::try_new(1, 8).expect("one input slot");
        let source = pool
            .try_copy_mut(b"abc")
            .expect("input fits")
            .expect("vacant slot")
            .freeze();
        let input = NonEmpty::try_new(source.into_shared().into()).expect("nonempty input");
        let body = Ingress::try_three(3, &mut ledger, &mut credit::Disabled, input).expect("body");
        let mut event = Released {
            pool: &pool,
            available: None,
        };
        assert!(matches!(
            body.release().try_discard(&mut ledger, &mut event),
            credit::Discard::Applied,
        ));
        assert_eq!(event.available, Some(1));
        assert!(ledger.retained().is_empty());
    });
}
