use crate::common::{CREDIT, Ingress, Released, Trace};
use dope_test::alloc::Tracker;
use o3::buffer::storage::{NonEmpty, Shared};
use o3::buffer::{pool, resident, segments};
use o3::mem::slot::Vacant;
use sark_core::body::flow;
use sark_core::body::{
    self,
    credit::{self, Account},
};
use std::{mem::MaybeUninit, ptr};

#[test]
fn failed_join_keeps_credit() {
    Account::new().scope(|mut ledger| {
        let mut trace = Trace::default();
        let second = b"two";
        let inputs = [b"one".as_slice(), b"", second]
            .map(|bytes| NonEmpty::try_new(Shared::<resident::State<'_>>::from(bytes)).ok());
        let (body, result) =
            Ingress::try_retained(6, &mut ledger, &mut trace, inputs).expect("unfinished body");
        let [first, empty, rejected] = result.expect("native metadata");
        assert!(matches!((first, empty), (Ok(3), Ok(0))));
        let Err(flow::PushError::Codec(rejected)) = rejected else {
            panic!("expected segment cap rejection");
        };
        let (source, error) = rejected.into_parts();
        assert!(
            matches!(error, segments::raw::JoinError::Segments(segments::Error::SegmentCap(cause))
            if cause.requested.get() == 2 && cause.available == 1)
        );
        let source = source.expect("rejected owner");
        assert_eq!(
            source.contiguous().map(<[u8]>::as_ptr),
            Some(second.as_ptr())
        );
        drop(source);
        assert_eq!(body.len(), 3);
        assert_eq!(ledger.retained(), CREDIT);
        assert!(trace.changes == [credit::Mutation::Reserved(CREDIT)]);
        assert!(body.release().try_abandon(&mut ledger, &mut trace).is_ok());
        assert!(ledger.retained().is_empty());
    });
}

#[test]
fn abandon_then_reset() {
    let mut account = Account::new();
    account.scope(|mut ledger| {
        let mut trace = Trace::default();
        let body = Ingress::try_three(3, &mut ledger, &mut trace, b"abc".into()).expect("body");
        body.release().discard(&mut trace);
        assert_eq!(ledger.retained(), CREDIT);
        trace.released(credit::Disposition::Discarded);
    });
    assert_eq!(account.retained(), CREDIT);
    account = Account::new();
    assert!(account.retained().is_empty());
}

#[test]
fn pooled_loan() {
    let pool = pool::Pool::try_new(1, 8).expect("one retained input slot");
    let mut trace = Trace {
        changes: Vec::with_capacity(2),
    };
    for (declared, discard) in [(3, true), (4, false), (3, false)] {
        Account::new().scope(|mut ledger| {
            let source = pool
                .try_copy_mut(b"abc")
                .expect("input fits")
                .expect("vacant slot")
                .freeze();
            let pointer = source.as_ref().as_ptr();
            let input = NonEmpty::try_new(source.into_shared().into()).expect("nonempty input");
            if discard {
                let body = Ingress::try_three(declared, &mut ledger, &mut credit::Disabled, input)
                    .expect("body");
                let mut event = Released {
                    pool: &pool,
                    available: None,
                };
                assert!(matches!(
                    body.release().try_discard(&mut ledger, &mut event),
                    credit::Discard::Applied
                ));
                assert_eq!(event.available, Some(1));
                assert!(ledger.retained().is_empty());
                return;
            }
            let body = Ingress::try_three(declared, &mut ledger, &mut trace, input).expect("body");
            assert_eq!(ledger.retained(), CREDIT);
            assert_eq!(pool.available(), 0);
            let result = Tracker::no_alloc(|| body.try_buffered());
            assert_eq!(pool.available(), 0);
            let kind = match result {
                Ok(body) => {
                    assert_eq!(declared, 3);
                    let mut storage = MaybeUninit::uninit();
                    let owner =
                        Vacant::new(&mut storage).insert(body.admit(&mut ledger, &mut trace));
                    let slot = ptr::from_ref(&*owner).cast::<()>();
                    let source = flow::Receiver::complete(owner)
                        .ok()
                        .expect("segmented projection");
                    assert_eq!(ptr::from_ref(&*source).cast::<()>(), slot);
                    assert_eq!(
                        source
                            .as_ref()
                            .and_then(|source| source.contiguous())
                            .map(<[u8]>::as_ptr),
                        Some(pointer)
                    );
                    assert!(ledger.retained().is_empty());
                    assert_eq!(pool.available(), 0);
                    drop(source);
                    credit::Disposition::Admitted
                }
                Err(rejected) => {
                    let (body, error) = rejected.into_parts();
                    assert_eq!(declared, 4);
                    assert_eq!(body.len(), 3);
                    assert_eq!(
                        error,
                        body::Error::LengthMismatch {
                            actual: 3,
                            declared: 4
                        }
                    );
                    assert_eq!(ledger.retained(), CREDIT);
                    assert_eq!(trace.changes.len(), 1);
                    assert!(body.release().try_abandon(&mut ledger, &mut trace).is_ok());
                    credit::Disposition::Discarded
                }
            };
            assert_eq!(pool.available(), 1);
            assert!(ledger.retained().is_empty());
            trace.released(kind);
            trace.changes.clear();
        });
    }
}
