pub mod common;

use common::{BodyStorage, Trace};
use o3::buffer::storage::{NonEmpty, Shared};

use o3::buffer::{pool, resident};
use sark_core::body::{Segmented, credit, credit::raw::Account};
use std::mem::{self, MaybeUninit};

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
        let source = pool
            .try_copy_mut(b"abc")
            .expect("input fits")
            .expect("vacant slot")
            .freeze();
        let mut storage = MaybeUninit::uninit();
        let mut body = BodyStorage::<Segmented>::start(
            &mut storage,
            BodyStorage::retained(3).expect("admitted body"),
            &ledger,
        );
        assert!(
            unsafe {
                BodyStorage::seed(
                    &mut body,
                    &mut ledger,
                    &mut credit::Disabled,
                    NonEmpty::try_new(Shared::<resident::State<'_>>::from(source.into_shared()))
                        .expect("nonempty retained input"),
                )
            }
            .is_ok()
        );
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
