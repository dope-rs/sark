use sark_core::body::flow;
pub mod common;

use common::{BodyStorage, CREDIT, LIMITS, Trace};
use dope_test::alloc::Tracker;
use o3::buffer::storage::{NonEmpty, Shared};
use o3::buffer::{pool, resident, segments};
use o3::mem::slot;
use sark_core::body::{self, Segmented, admit::Buffered, credit, credit::raw::Account};
use std::{convert::Infallible, mem::MaybeUninit, ptr};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn failed_join_keeps_credit() {
    Account::new().scope(|mut ledger| {
        let root = segments::raw::Header::try_new(segments::Plan {
            segments: 1,
            chains: 0,
        })
        .expect("native metadata");
        let mut storage = MaybeUninit::uninit();
        let body = flow::raw::Receiver::<'_, Segmented, (), Infallible>::start(
            slot::Vacant::new(&mut storage),
            Default::default(),
            BodyStorage::retained(6).expect("unfinished body"),
        );
        body.into_uninit();
        // SAFETY: the old destructor ended; this account alone owns the initialized body.
        let mut body = unsafe { ledger.bind_mut(storage.assume_init_mut()).into_slot() };
        let mut trace = Trace::default();
        let second = b"two";
        let [first, rejected] = [b"one", second].map(|bytes| {
            // SAFETY: both fresh inline owners have no foreign keys or loans; only root may join them.
            unsafe {
                flow::raw::Receiver::join(
                    &mut body.reborrow(),
                    &mut ledger,
                    &mut trace,
                    segments::raw::Data::new(Shared::<resident::State<'_>>::from(bytes.as_slice())),
                    &root,
                    LIMITS,
                    LIMITS,
                )
            }
        });
        assert!(first.is_ok());
        assert!(matches!(&rejected, Err(flow::PushError::Codec(_))));
        if let Err(flow::PushError::Codec(rejected)) = rejected {
            let (source, error) = rejected.into_parts();
            assert!(matches!(error, segments::Error::SegmentCapacity(cause)
                if cause.requested.get() == 2 && cause.available == 1));
            assert_eq!(
                source
                    .expect("rejected owner")
                    .contiguous()
                    .map(<[u8]>::as_ptr),
                Some(second.as_ptr())
            );
        }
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
        let mut storage = MaybeUninit::uninit();
        let mut body = BodyStorage::<Segmented>::start(
            &mut storage,
            BodyStorage::retained(3).expect("unfinished body fixture"),
            &ledger,
        );
        let mut trace = Trace::default();
        assert!(
            unsafe { BodyStorage::seed(&mut body, &mut ledger, &mut trace, b"abc".into()) }.is_ok()
        );
        body.release().discard(&mut trace);
        assert_eq!(ledger.retained(), CREDIT);
        assert!(
            trace.changes
                == [
                    credit::Mutation::Reserved(CREDIT),
                    credit::Mutation::Released {
                        credit: CREDIT,
                        disposition: credit::Disposition::Discarded
                    },
                ]
        );
    });
    assert_eq!(account.retained(), CREDIT);
    account = Account::new();
    assert!(account.retained().is_empty());
}

#[test]
fn completion_keeps_owners() {
    for declared in [4, 3] {
        Account::new().scope(|mut ledger| {
            let pool = pool::Pool::try_new(1, 8).expect("one retained input slot");
            let source = pool
                .try_copy_mut(b"abc")
                .expect("input fits")
                .expect("vacant slot")
                .freeze();
            let pointer = source.as_ref().as_ptr();
            let mut storage = MaybeUninit::uninit();
            let mut body = BodyStorage::<Segmented>::start(
                &mut storage,
                BodyStorage::retained(declared).expect("unfinished body fixture"),
                &ledger,
            );
            let mut trace = Trace {
                changes: Vec::with_capacity(2),
            };
            assert!(
                unsafe {
                    BodyStorage::seed(
                        &mut body,
                        &mut ledger,
                        &mut trace,
                        NonEmpty::try_new(Shared::<resident::State<'_>>::from(
                            source.into_shared(),
                        ))
                        .expect("nonempty retained input"),
                    )
                }
                .is_ok()
            );
            assert_eq!(ledger.retained(), CREDIT);
            assert_eq!(pool.available(), 0);
            body.into_uninit();
            let finished = storage.as_mut_ptr();
            // SAFETY: the union retains both layouts and no body loan crosses the transition.
            let (result, count) = Tracker::count(|| unsafe {
                flow::raw::Receiver::<'_, Segmented, (), Infallible>::into_body_at(finished.cast())
            });
            assert_eq!(count, 0);
            assert_eq!(pool.available(), 0);
            let kind = match result {
                Ok(()) => {
                    let body = unsafe {
                        ledger
                            .bind_mut(&mut *finished.cast::<flow::raw::Receiver<
                                '_,
                                Segmented,
                                (),
                                Infallible,
                                Buffered,
                            >>())
                            .into_slot()
                    };
                    assert_eq!(declared, 3);
                    let owner = body.admit(&mut ledger, &mut trace);
                    let slot = ptr::from_ref(&*owner).cast::<()>();
                    let source = flow::raw::Receiver::complete(owner)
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
                Err(error) => {
                    let body = unsafe {
                        ledger
                            .bind_mut(&mut *finished.cast::<flow::raw::Receiver<
                                '_,
                                Segmented,
                                (),
                                Infallible,
                            >>())
                            .into_slot()
                    };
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
            assert!(
                trace.changes
                    == [
                        credit::Mutation::Reserved(CREDIT),
                        credit::Mutation::Released {
                            credit: CREDIT,
                            disposition: kind
                        },
                    ]
            );
        });
    }
}
