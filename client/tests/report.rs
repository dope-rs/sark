use dope::core::driver::schedule;
use dope_test::{harness::Executor, reclaim::Events};
use std::convert::Infallible;

use dope::core::Errno;
use dope::manifold::client::conn::Transmit;
use dope::manifold::network::conn::event::SendFailure;
use dope::manifold::network::conn::slot::transmit::Invalid;
use dope_fiber::reply::{self, Progress, layout, recv, usage};

use common::report::Error;
use o3::{
    base::cell::region,
    depot::{arena::slab::Vacancy, capacity::Count},
};
use sark_client::config::report::{self, Arm, Disarm, Failure, Never, Retain};
use sark_client::conn::{self, Kind};

pub mod common;

#[test]
fn retains_first_native() {
    for expected in [
        Transmit::Io(SendFailure::Queued(Errno::BAD_DESCRIPTOR)),
        Transmit::Rejected(SendFailure::WriteShutdown(Vacancy::Full.into())),
        Transmit::Invalid(Invalid::SettleStale),
    ] {
        region::Token::scope(|mut token| {
            let state = <Never as report::raw::Policy<Infallible>>::vacant(&token);
            // SAFETY: Never stores no pool edge; this token owns the local state.
            <Never as report::raw::Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Transmit(expected),
            );
            <Never as report::raw::Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Receive(Errno::CANCELED),
            );
            <Never as report::raw::Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Transmit(Transmit::Io(SendFailure::Terminal(Errno::CANCELED))),
            );
            <Never as report::raw::Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Receive(Errno::BAD_DESCRIPTOR),
            );
            assert!(matches!(
                unsafe { <Never as report::raw::Policy<Infallible>>::arm(&Never, &state, &mut token) },
                Arm::Failed(conn::Error::Transmit { error, receive: Some(errno), wire: None })
                    if error == expected && errno == Errno::CANCELED
            ));
            <Never as report::raw::Policy<Infallible>>::clear(&state, &mut token);
            assert!(matches!(
                unsafe {
                    <Never as report::raw::Policy<Infallible>>::arm(&Never, &state, &mut token)
                },
                Arm::Ready,
            ));
        });
    }
}

#[test]
fn retains_wire_borrow() {
    use std::task::Poll;

    use dope::{
        core::driver::settings,
        manifold::{client::close, timing::Balanced},
    };

    let text = String::from("original wire failure");
    let expected = Transmit::Rejected(SendFailure::Direct(Vacancy::IdentityExhausted.into()));
    let pool =
        <Retain as report::raw::Policy<&str>>::try_pool(Count::new(1)).expect("failure store");
    let mut retired = Events::default();
    Executor((), settings::Config::for_profile::<Balanced>()).try_run(
        &mut retired,
        |core, _: &mut (), _| {
            let (_, life, control) = core.split();
            let driver = life.context();
            let layout = layout::Layout::new(
                layout::Capacity::new(
                    layout::Lanes::new(1),
                    layout::Entries::new(2),
                    layout::Data::new(1),
                    usage::Bytes::new(1),
                    1,
                ),
                layout::Limit::new(
                    layout::Data::new(1),
                    usage::Bytes::new(1),
                    1,
                ),
            )
            .expect("reply layout");
            // SAFETY: every armed state and published cause ends before the enclosing pool.
            for is_wire in [false, true] {
                let arena = reply::raw::Storage::<(), usage::Usage>::try_new(
                    layout, driver.region_token().proof(),
                )
                    .expect("reply storage")
                    .try_arena::<Error, ()>()
                    .expect("reply arena");
                let lane = arena.try_lane(reply::raw::LaneIndex::ZERO).expect("reply lane");
                let (io, issue) = driver.regions_mut();
                let first = reply::raw::Receiver::try_new(lane, io, issue, [recv::Accepted::Unit], ())
                    .expect("first reply");
                let second = reply::raw::Receiver::try_new(lane, io, issue, [recv::Accepted::Unit], ())
                    .expect("second reply");
                let state = <Retain as report::raw::Policy<&str>>::vacant(driver.region_token());
                assert!(matches!(
                    unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &state, driver.region_token()) },
                    Arm::Ready,
                ));
                <Retain as report::raw::Policy<&str>>::failed(
                    &state,
                    driver.region_token(),
                    Failure::Receive(Errno::BAD_DESCRIPTOR),
                );
                let wire = Failure::Wire(text.as_str());
                let send = Failure::Transmit(expected);
                for cause in if is_wire { [wire, send] } else { [send, wire] } {
                    <Retain as report::raw::Policy<&str>>::failed(&state, driver.region_token(), cause);
                }
                let retained = match unsafe {
                    <Retain as report::raw::Policy<&str>>::arm(&pool, &state, driver.region_token())
                } {
                    Arm::Failed(cause) => Some(cause),
                    _ => None,
                }.expect("original wire and native causes");
                for pending in [true, false] {
                    let progress = {
                        let turn = control.begin();
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        <Retain as report::raw::Policy<&str>>::retire(
                            &state,
                            driver.region_token(),
                            lane,
                            work,
                            close::Reason::Transport,
                        )
                    };
                    assert_eq!(matches!(progress, Progress::Pending(_)), pending);
                    let (Progress::Complete(depth) | Progress::Pending(depth)) = progress;
                    assert_eq!(depth.get(), usize::from(pending));
                    if pending {
                        assert!(matches!(
                            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &state, driver.region_token()) },
                            Arm::Failed(conn::Error::Transmit { error, receive: Some(errno), wire: Some(_) })
                                if error == expected && errno == Errno::BAD_DESCRIPTOR
                        ));
                    }
                }
                for entry in [first, second] {
                    assert!(matches!(
                        entry.poll_unit(driver.region_token(), None),
                        Poll::Ready(Err(Error::Connection(Kind::Wire)))
                    ));
                    assert!(matches!(
                        entry.poll_unit(driver.region_token(), None),
                        Poll::Ready(Ok(()))
                    ));
                    entry.retire();
                }
                assert!(retained.kind() == Kind::Wire);
                let (error, receive, detail) = match retained {
                    conn::Error::Transmit { error, receive, wire: Some(detail) } => Some((error, receive, detail)),
                    _ => None,
                }.expect("published connection causes");
                assert_eq!(error, expected);
                assert_eq!(receive, Some(Errno::BAD_DESCRIPTOR));
                assert_eq!(*detail, text);
                assert!(std::ptr::eq((*detail).as_ptr(), text.as_ptr()));
                assert!(matches!(
                    unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &state, driver.region_token()) },
                    Arm::Exhausted,
                ));
                drop(detail);
                assert!(matches!(
                    unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &state, driver.region_token()) },
                    Arm::Ready,
                ));
                <Retain as report::raw::Policy<&str>>::clear(&state, driver.region_token());
            }
        },
    ).expect("native life");
    assert!(
        retired.0.is_empty(),
        "unexpected retired operations: {:?}",
        retired.0
    );
}

#[test]
fn slot_reuses_and_retains() {
    let text = String::from("borrowed");
    let pool = <Retain as report::raw::Policy<&str>>::try_pool(Count::new(1));
    let pool = pool.expect("test operation must succeed");
    region::Token::scope(|mut token| {
        // SAFETY: both states and their retained views use this one enclosing pool.
        let first = <Retain as report::raw::Policy<&str>>::vacant(&token);
        let second = <Retain as report::raw::Policy<&str>>::vacant(&token);
        assert!(matches!(
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &first, &mut token) },
            Arm::Ready
        ));
        assert!(matches!(
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &first, &mut token) },
            Arm::Ready
        ));
        assert!(matches!(
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &second, &mut token) },
            Arm::Exhausted
        ));
        assert!(matches!(
            <Retain as report::raw::Policy<&str>>::disarm(&first, &mut token),
            Disarm::Vacant
        ));
        assert!(matches!(
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &second, &mut token) },
            Arm::Ready
        ));
        <Retain as report::raw::Policy<&str>>::failed(
            &second,
            &mut token,
            Failure::Wire(text.as_str()),
        );
        let detailed =
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &second, &mut token) };
        assert!(matches!(&detailed, Arm::Failed(conn::Error::Wire { .. })));
        let Arm::Failed(error) = detailed else { return };
        <Retain as report::raw::Policy<&str>>::clear(&second, &mut token);
        let (detail, receive) = match error {
            conn::Error::Wire { detail, receive } => Some((detail, receive)),
            _ => None,
        }
        .expect("retained wire report");
        assert_eq!(*detail, text);
        assert_eq!(receive, None);
        assert!(matches!(
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &first, &mut token) },
            Arm::Exhausted
        ));
        drop(detail);
        assert!(matches!(
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &first, &mut token) },
            Arm::Ready
        ));
        <Retain as report::raw::Policy<&str>>::failed(
            &second,
            &mut token,
            Failure::Receive(Errno::BAD_DESCRIPTOR),
        );
        assert!(matches!(
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &second, &mut token) },
            Arm::Failed(conn::Error::Receive { errno }) if errno == Errno::BAD_DESCRIPTOR
        ));
        <Retain as report::raw::Policy<&str>>::clear(&second, &mut token);
        assert!(matches!(
            unsafe { <Retain as report::raw::Policy<&str>>::arm(&pool, &second, &mut token) },
            Arm::Exhausted
        ));
    });
}

#[test]
fn receive_survives_turns() {
    region::Token::scope(|mut token| {
        let state = <Never as report::raw::Policy<Infallible>>::vacant(&token);
        // SAFETY: Never stores no pool edge; this token owns the local state.
        for (first, next) in [
            (Errno::BAD_DESCRIPTOR, Errno::CANCELED),
            (Errno::CANCELED, Errno::BAD_DESCRIPTOR),
        ] {
            <Never as report::raw::Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Receive(first),
            );
            <Never as report::raw::Policy<Infallible>>::failed(
                &state,
                &mut token,
                Failure::Receive(next),
            );
            assert!(matches!(
                unsafe { <Never as report::raw::Policy<Infallible>>::arm(&Never, &state, &mut token) },
                Arm::Failed(conn::Error::Receive { errno }) if errno == first
            ));
            <Never as report::raw::Policy<Infallible>>::clear(&state, &mut token);
            assert!(matches!(
                unsafe {
                    <Never as report::raw::Policy<Infallible>>::arm(&Never, &state, &mut token)
                },
                Arm::Ready,
            ));
        }
    });
}
