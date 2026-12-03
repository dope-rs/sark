pub mod common;
use common::{BodyStorage, CREDIT};
use sark_core::body::{
    Segmented,
    credit::{self, raw::Account},
};
use std::mem::MaybeUninit;

#[test]
fn releases_are_independent() {
    Account::new().scope(|mut first| {
        let mut slot_a = MaybeUninit::uninit();
        let (mut left, _) = BodyStorage::<Segmented>::start(
            &mut slot_a,
            BodyStorage::retained(3).expect("body"),
            &first,
        );
        assert!(
            unsafe {
                BodyStorage::seed(&mut left, &mut first, &mut credit::Disabled, b"abc".into())
            }
            .is_ok()
        );
        let mut slot_b = MaybeUninit::uninit();
        let (mut later, _) = BodyStorage::<Segmented>::start(
            &mut slot_b,
            BodyStorage::retained(3).expect("body"),
            &first,
        );
        assert!(
            unsafe {
                BodyStorage::seed(&mut later, &mut first, &mut credit::Disabled, b"abc".into())
            }
            .is_ok()
        );
        Account::new().scope(|mut second| {
            let mut slot_c = MaybeUninit::uninit();
            let (mut right, _) = BodyStorage::<Segmented>::start(
                &mut slot_c,
                BodyStorage::retained(3).expect("body"),
                &second,
            );
            assert!(
                unsafe {
                    BodyStorage::seed(
                        &mut right,
                        &mut second,
                        &mut credit::Disabled,
                        b"abc".into(),
                    )
                }
                .is_ok()
            );
            assert_eq!(first.retained().bytes(), 6);
            assert!(matches!(
                later.release().try_discard(&mut first, credit::Disabled),
                credit::Discard::Applied
            ));
            assert_eq!(first.retained(), CREDIT);
            assert_eq!(second.retained(), CREDIT);
            assert!(matches!(
                left.release().try_discard(&mut first, credit::Disabled),
                credit::Discard::Applied
            ));
            assert!(first.retained().is_empty());
            assert_eq!(second.retained(), CREDIT);
            assert!(matches!(
                right.release().try_discard(&mut second, credit::Disabled),
                credit::Discard::Applied
            ));
            assert!(second.retained().is_empty());
        });
    });
}
