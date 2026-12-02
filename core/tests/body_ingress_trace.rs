pub mod common;

use o3::buffer::storage::Shared;
use common::{CREDIT, LIMITS, trace::Trace};

use core::convert::Infallible;
use o3::buffer::{pool, resident, segments};
use sark_core::body::{Body, Release as _, Segmented, credit, credit::raw::Account};
use std::mem::{self, MaybeUninit};

#[test]
fn constructs_by_policy() {
    use credit::Evidence as _;
    let disabled = credit::Disabled::new();
    let amount = credit::Disabled::credit(CREDIT.bytes(), CREDIT.chunks());
    assert!(amount.is_empty());
    assert!(<Infallible as credit::Mode>::head().is_none());
    assert_eq!(mem::size_of_val(&disabled), 0);
    let mut trace = Trace::default();
    trace.head();
    trace.reserved(credit::Amount::default());
    trace.build_ready();
    assert!(trace.changes == [credit::Mutation::Head, credit::Mutation::BuildReady]);
}

struct Released<'a> {
    pool: &'a pool::Pool,
    available: Option<usize>,
}

impl credit::Evidence for Released<'_> {
    type Change = credit::Mutation;

    fn record(&mut self, change: Self::Change) {
        if matches!(change, credit::Mutation::Released { .. }) {
            self.available = Some(self.pool.available());
        }
    }
}

#[test]
fn release_follows_drop() {
    Account::new().scope(|mut ledger| {
        let pool = pool::Pool::try_new(1, 8).expect("one input slot");
        let source = pool.try_copy(b"abc").expect("input fits").expect("vacant slot");
        let mut storage = MaybeUninit::uninit();
        let (mut body, _) = common::start::<Segmented, _>(
            &mut storage, common::retained(3).expect("admitted body"), &ledger,
        );
        assert!(Body::<'_, Segmented>::append(
            &mut body.reborrow(), &mut ledger, &mut credit::Disabled,
            segments::raw::Data::new(Shared::<resident::State<'_>>::from(source.into_shared())), LIMITS, LIMITS,
        ).is_ok());
        let mut event = Released { pool: &pool, available: None ,};
        assert!(matches!(
            Body::release(body).try_discard(&mut ledger, &mut event),
            credit::Discard::Applied,
        ));
        assert_eq!(event.available, Some(1));
        assert!(ledger.retained().is_empty());
    });
}
