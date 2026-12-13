use dope::core::driver::schedule;
use dope_test::harness::Executor;
use std::convert::Infallible;

use dope::core::Errno;
use dope::manifold::client::conn::Transmit;
use dope::manifold::network::conn::event::SendFailure;
use dope::manifold::network::conn::slot::transmit::Invalid;
use dope_fiber::reply::{Progress, layout, recv, store, usage};

use common::report::Error;
use o3::{
    base::cell::region,
    depot::{arena::slab::Vacancy, capacity::Count},
};
use sark_client::config::report::{Arm, Disarm, Failure, Never, Policy, Retain};
use sark_client::conn::{self, Kind};

pub mod common;

#[test]
fn retains_first_native() {
    let bad = Errno::BAD_DESCRIPTOR;
    let cancel = Errno::CANCELED;
    let queued = Transmit::Io(SendFailure::Queued(bad));
    let full = Transmit::Rejected(SendFailure::WriteShutdown(Vacancy::Full.into()));
    let stale = Transmit::Invalid(Invalid::SettleStale);
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let state = <Never as Policy<Infallible>>::vacant(&token);
        for (send, first, next) in [
            (Some(queued), cancel, bad),
            (Some(full), cancel, bad),
            (Some(stale), cancel, bad),
            (None, bad, cancel),
            (None, cancel, bad),
        ] {
            if let Some(send) = send {
                <Never as Policy<Infallible>>::failed(&state, &mut token, Failure::Transmit(send));
            }
            <Never as Policy<Infallible>>::failed(&state, &mut token, Failure::Receive(first));
            if send.is_some() {
                let last = Transmit::Io(SendFailure::Terminal(cancel));
                <Never as Policy<Infallible>>::failed(&state, &mut token, Failure::Transmit(last));
            }
            <Never as Policy<Infallible>>::failed(&state, &mut token, Failure::Receive(next));
            let Arm::Failed(error) = <Never as Policy<Infallible>>::arm(&Never, &state, &mut token)
            else {
                unreachable!("native")
            };
            match error {
                conn::Error::Transmit {
                    error,
                    receive,
                    wire: None,
                } => {
                    assert_eq!(send, Some(error));
                    assert_eq!(receive, Some(first));
                }
                conn::Error::Receive { errno } => assert_eq!((send, errno), (None, first)),
                _ => unreachable!("cause"),
            }
            <Never as Policy<Infallible>>::clear(&state, &mut token);
            assert!(matches!(
                <Never as Policy<Infallible>>::arm(&Never, &state, &mut token),
                Arm::Ready,
            ));
        }
    });
}

#[test]
fn retains_wire_borrow() {
    use std::task::Poll;

    use dope::{
        core::driver::settings,
        manifold::{client::close, timing::Balanced},
    };

    let text = String::from("original wire failure");
    let expected = Transmit::Rejected(SendFailure::Direct(Vacancy::NoIdentity.into()));
    let mut reports = None;
    let pool =
        <&Retain as Policy<&str>>::try_pool(Count::new(1), &mut reports).expect("failure store");
    Executor((), settings::Config::for_profile::<Balanced>()).try_clean(
        |core, _: &mut (), seed| {
            let (_, life, control) = core.split();
            let driver = life.context();
            let layout = layout::Layout::bounded(layout::Capacity::new(
                layout::Lanes::new(1),
                layout::Entries::new(2),
                layout::Data::new(1),
                usage::Bytes::new(1),
                1,
            ))
            .expect("reply layout");
            let arena = store::Arena::<(), usage::Usage, Error>::try_new(
                layout,
                driver.state_token(),
                seed,
            )
            .expect("reply arena");
            let lane = arena.try_lane(store::LaneIndex::ZERO).expect("reply lane");
            for is_wire in [false, true] {
                let (io, issue) = driver.regions_mut();
                let replies = [(); 2].map(|()| {
                    lane.try_register(io, issue, [recv::Accepted::Unit], ((), None))
                        .expect("reply")
                });
                let state = <&Retain as Policy<&str>>::vacant(io);
                assert!(matches!(
                    <&Retain as Policy<&str>>::arm(&pool, &state, io),
                    Arm::Ready,
                ));
                let recv = Failure::Receive(Errno::BAD_DESCRIPTOR);
                let wire = Failure::Wire(text.as_str());
                let send = Failure::Transmit(expected);
                for cause in if is_wire { [recv, wire, send] } else { [recv, send, wire] } {
                    <&Retain as Policy<&str>>::failed(&state, io, cause);
                }
                let Arm::Failed(retained) = <&Retain as Policy<&str>>::arm(&pool, &state, io) else {
                    unreachable!("retained")
                };
                for pending in [true, false] {
                    let progress = {
                        let turn = control.begin();
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        <&Retain as Policy<&str>>::retire(
                            &state,
                            io,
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
                            <&Retain as Policy<&str>>::arm(&pool, &state, io),
                            Arm::Failed(conn::Error::Transmit { error, receive: Some(errno), wire: Some(_) })
                                if error == expected && errno == Errno::BAD_DESCRIPTOR
                        ));
                    }
                }
                for entry in replies {
                    for result in [Err(Error::Connection(Kind::Wire)), Ok(())] {
                        assert_eq!(entry.poll_unit(io, None), Poll::Ready(result));
                    }
                    entry.retire_in(io).expect("retire reply");
                }
                assert_eq!(retained.kind(), Kind::Wire);
                let conn::Error::Transmit { error, receive, wire: Some(detail) } = retained else {
                    unreachable!("transmit")
                };
                assert_eq!(error, expected);
                assert_eq!(receive, Some(Errno::BAD_DESCRIPTOR));
                assert_eq!(*detail, text);
                assert!(std::ptr::eq((*detail).as_ptr(), text.as_ptr()));
                assert!(matches!(
                    <&Retain as Policy<&str>>::arm(&pool, &state, io),
                    Arm::Exhausted,
                ));
                drop(detail);
                assert!(matches!(
                    <&Retain as Policy<&str>>::arm(&pool, &state, io),
                    Arm::Ready,
                ));
                <&Retain as Policy<&str>>::clear(&state, io);
            }
        },
    ).expect("native life");
}

#[test]
fn slot_reuses_and_retains() {
    let text = String::from("borrowed");
    let mut reports = None;
    let pool = <&Retain as Policy<&str>>::try_pool(Count::new(1), &mut reports).expect("pool");
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let first = <&Retain as Policy<&str>>::vacant(&token);
        let second = <&Retain as Policy<&str>>::vacant(&token);
        for _ in 0..2 {
            assert!(matches!(
                <&Retain as Policy<&str>>::arm(&pool, &first, &mut token),
                Arm::Ready
            ));
        }
        assert!(matches!(
            <&Retain as Policy<&str>>::arm(&pool, &second, &mut token),
            Arm::Exhausted
        ));
        assert!(matches!(
            <&Retain as Policy<&str>>::disarm(&first, &mut token),
            Disarm::Vacant
        ));
        assert!(matches!(
            <&Retain as Policy<&str>>::arm(&pool, &second, &mut token),
            Arm::Ready
        ));
        <&Retain as Policy<&str>>::failed(&second, &mut token, Failure::Wire(text.as_str()));
        let Arm::Failed(conn::Error::Wire { detail, receive }) =
            <&Retain as Policy<&str>>::arm(&pool, &second, &mut token)
        else {
            unreachable!("wire")
        };
        <&Retain as Policy<&str>>::clear(&second, &mut token);
        assert_eq!(*detail, text);
        assert_eq!(receive, None);
        assert!(matches!(
            <&Retain as Policy<&str>>::arm(&pool, &first, &mut token),
            Arm::Exhausted
        ));
        drop(detail);
        assert!(matches!(
            <&Retain as Policy<&str>>::arm(&pool, &first, &mut token),
            Arm::Ready
        ));
        <&Retain as Policy<&str>>::failed(
            &second,
            &mut token,
            Failure::Receive(Errno::BAD_DESCRIPTOR),
        );
        assert!(matches!(
            <&Retain as Policy<&str>>::arm(&pool, &second, &mut token),
            Arm::Failed(conn::Error::Receive { errno }) if errno == Errno::BAD_DESCRIPTOR
        ));
        <&Retain as Policy<&str>>::clear(&second, &mut token);
        assert!(matches!(
            <&Retain as Policy<&str>>::arm(&pool, &second, &mut token),
            Arm::Exhausted
        ));
    });
}
