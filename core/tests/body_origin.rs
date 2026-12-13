pub mod common;
use common::{CREDIT, Ingress};
use sark_core::body::credit::{Account, Amount, Disabled, Discard};

#[test]
fn releases_are_independent() {
    Account::new().scope(|mut first| {
        let left = Ingress::try_three(3, &mut first, &mut Disabled, b"abc".into()).expect("body");
        let later = Ingress::try_three(3, &mut first, &mut Disabled, b"abc".into()).expect("body");
        Account::new().scope(|mut second| {
            let right =
                Ingress::try_three(3, &mut second, &mut Disabled, b"abc".into()).expect("body");
            assert_eq!(first.retained().bytes(), 6);
            for (body, balance) in [(later, CREDIT), (left, Amount::default())] {
                assert!(matches!(
                    body.release().try_discard(&mut first, Disabled),
                    Discard::Applied
                ));
                assert_eq!(first.retained(), balance);
                assert_eq!(second.retained(), CREDIT);
            }
            assert!(matches!(
                right.release().try_discard(&mut second, Disabled),
                Discard::Applied
            ));
            assert!(second.retained().is_empty());
        });
    });
}
