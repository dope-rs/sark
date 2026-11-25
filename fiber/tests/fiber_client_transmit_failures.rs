use std::convert::Infallible;

use dope::core::Errno;
use dope::manifold::client::conn::Transmit;
use dope::manifold::network::connection::event::SendFailure;
use dope::manifold::network::connection::slot::transmit::Invalid;
use dope_fiber::reply::{self, Progress, layout, recv, usage};

pub mod common;
use o3::{
    base::cell::region,
    depot::{arena::slab::Vacancy, capacity::Count},
};
use sark_client::conn::{Error, Kind};
use sark_client::config::report::{Arm, Failure, Never, Policy, Retain};

#[test]
fn native_causes_keep_first_failure() {
    for expected in [
        Transmit::Io(SendFailure::Queued(Errno::BAD_DESCRIPTOR)),
        Transmit::Rejected(SendFailure::WriteShutdown(Vacancy::Full.into())),
        Transmit::Invalid(Invalid::SettleStale),
    ] {
        region::Token::scope(|mut token| {
            let state = <Never as Policy<Infallible>>::vacant(&token);
            <Never as Policy<Infallible>>::failed(&state, &mut token, Failure::Transmit(expected));
            <Never as Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Receive(Errno::CANCELED),
            );
            <Never as Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Transmit(Transmit::Io(SendFailure::Terminal(Errno::CANCELED))),
            );
            <Never as Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Receive(Errno::BAD_DESCRIPTOR),
            );
            assert!(matches!(
                <Never as Policy<Infallible>>::arm(&Never, &state, &mut token),
                Arm::Failed(Error::Transmit { error, receive: Some(errno), wire: None })
                    if error == expected && errno == Errno::CANCELED
            ));
            <Never as Policy<Infallible>>::clear(&state, &mut token);
            assert!(matches!(
                <Never as Policy<Infallible>>::arm(&Never, &state, &mut token),
                Arm::Ready,
            ));
        });
    }
}

#[test]
fn wire_and_native_causes_retain_the_original_borrow() {
    use std::task::Poll;

    use dope::{
        core::driver::{ settings},
        manifold::{client::close, timing::Balanced},
    };

    let text = String::from("original wire failure");
    let expected = Transmit::Rejected(SendFailure::Direct(Vacancy::IdentityExhausted.into()));
    let pool = <Retain as Policy<&str>>::try_pool(Count::new(1)).expect("failure store");
    let source = <Retain as Policy<&str>>::source(&pool);
    dope_test::scope::Driver::new(settings::Config::for_profile::<Balanced>()).with_scope(
        |scope| {
            let (_, mut driver, mut control) = scope.split();
            let layout = layout::Layout::single(
                layout::Entries::new(2),
                layout::Limit::new(
                    layout::Data::new(1),
                    usage::Bytes::new(1),
                    usage::Values::new(1),
                ),
            )
            .expect("reply layout");
            for wire_first in [false, true] {
                let arena = reply::Storage::try_new(layout, driver.region_token().proof())
                    .expect("reply storage")
                    .try_arena()
                    .expect("reply arena");
                let lane = arena.try_lane(reply::LaneIndex::ZERO).expect("reply lane");
                let first = lane.register(driver.region_token(), recv::Accepted::Payload, ())
                    .expect("first reply");
                let second = lane.register(driver.region_token(), recv::Accepted::Payload, ())
                    .expect("second reply");
                let state = <Retain as Policy<&str>>::vacant(driver.region_token());
                assert!(matches!(
                    <Retain as Policy<&str>>::arm(&source, &state, driver.region_token()),
                    Arm::Ready,
                ));
                <Retain as Policy<&str>>::failed(
                    &state,
                    driver.region_token(),
                    Failure::Receive(Errno::BAD_DESCRIPTOR),
                );
                let wire = Failure::Wire(text.as_str());
                let send = Failure::Transmit(expected);
                for cause in if wire_first { [wire, send] } else { [send, wire] } {
                    <Retain as Policy<&str>>::failed(&state, driver.region_token(), cause);
                }
                let retained = match <Retain as Policy<&str>>::arm(
                    &source, &state, driver.region_token(),
                ) {
                    Arm::Failed(cause) => cause,
                    _ => panic!("missing original causes"),
                };
                for pending in [true, false] {
                    let turn = control.begin();
                    turn.turn().app().share::<1, _>(|share| {
                        let progress = <Retain as Policy<&str>>::retire(
                            &state,
                            driver.region_token(),
                            lane,
                            share.work(),
                            close::Reason::Transport,
                        );
                        assert_eq!(matches!(progress, Progress::Pending(_)), pending);
                        assert_eq!(progress.depth().get(), usize::from(pending));
                    });
                    turn.ready_round(|_| {});
                    if pending {
                        assert!(matches!(
                            <Retain as Policy<&str>>::arm(&source, &state, driver.region_token()),
                            Arm::Failed(Error::Transmit { error, receive: Some(errno), wire: Some(_) })
                                if error == expected && errno == Errno::BAD_DESCRIPTOR
                        ));
                    }
                }
                for registration in [first, second] {
                    assert!(matches!(
                        registration.poll_next(driver.region_token(), None),
                        Poll::Ready(Some(_))
                    ));
                    assert!(matches!(
                        registration.poll_next(driver.region_token(), None),
                        Poll::Ready(None)
                    ));
                    registration.retire();
                }
                assert!(retained.kind() == Kind::Wire);
                let Error::Transmit { error, receive, wire: Some(detail) } = retained else {
                    panic!("lost published connection causes")
                };
                assert_eq!(error, expected);
                assert_eq!(receive, Some(Errno::BAD_DESCRIPTOR));
                assert_eq!(*detail, text);
                assert!(std::ptr::eq((*detail).as_ptr(), text.as_ptr()));
                assert!(matches!(
                    <Retain as Policy<&str>>::arm(&source, &state, driver.region_token()),
                    Arm::Exhausted,
                ));
                drop(detail);
                assert!(matches!(
                    <Retain as Policy<&str>>::arm(&source, &state, driver.region_token()),
                    Arm::Ready,
                ));
                <Retain as Policy<&str>>::clear(&state, driver.region_token());
            }
        },
        |_| {},
        |result| result.expect("reply retirement scope"),
    );
}
