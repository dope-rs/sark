pub mod common;

use std::mem::MaybeUninit;
use common::CREDIT;
use sark_core::body::{
    Receiving, Segmented,
    credit::{self, raw::Account},
};

#[test]
fn accounts_release_independently() {
    Account::new().scope(|mut first| {
        let mut left_slot = MaybeUninit::uninit();
        let (mut left, _) = common::start::<Segmented, _>(
            &mut left_slot, common::retained(3).expect("body"), &first,
        );
        assert!(common::seed(&mut left, &mut first, &mut credit::Disabled).is_ok());
        let mut later_slot = MaybeUninit::uninit();
        let (mut later, _) = common::start::<Segmented, _>(
            &mut later_slot, common::retained(3).expect("body"), &first,
        );
        assert!(common::seed(&mut later, &mut first, &mut credit::Disabled).is_ok());
        Account::new().scope(|mut second| {
            let mut right_slot = MaybeUninit::uninit();
            let (mut right, _) = common::start::<Segmented, _>(
                &mut right_slot, common::retained(3).expect("body"), &second,
            );
            assert!(common::seed(&mut right, &mut second, &mut credit::Disabled).is_ok());
            assert_eq!(first.retained().bytes(), 6);
            assert!(matches!(
                Receiving::release(later).try_discard(&mut first, credit::Disabled),
                credit::Discard::Applied
            ));
            assert_eq!(first.retained(), CREDIT);
            assert_eq!(second.retained(), CREDIT);
            assert!(matches!(
                Receiving::release(left).try_discard(&mut first, credit::Disabled),
                credit::Discard::Applied
            ));
            assert!(first.retained().is_empty());
            assert_eq!(second.retained(), CREDIT);
            assert!(matches!(
                Receiving::release(right).try_discard(&mut second, credit::Disabled),
                credit::Discard::Applied
            ));
            assert!(second.retained().is_empty());
        });
    });
}
