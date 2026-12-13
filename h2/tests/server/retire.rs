use crate::common::{
    capacity::RESPONSE_OK,
    hpack::{Fields, GET},
    protocol::{Session, conn::Control, session::Frame},
};
use dope_test::setup::Clock;
use o3::{
    base::{cell::region, time::Positive},
    buffer::resident,
    depot::{capacity::Count, heap::keyed},
};
use sark_core::http::field::metadata::block::Plan;
use sark_core::manifold::{
    deadline::{
        Phase, Poll,
        config::Config,
        control::{Change, Policy, Project, State, Transitions},
        timeline::Transition,
    },
    stream::Boundary,
};
use sark_h2::{
    conn::{config, event::Event},
    frame::{Block, numbers::ErrorCode},
    server::task::timers::{Critical, Due},
};
use std::time::Duration;

#[test]
fn partial_head_total() {
    let mut domain = resident::Domain::new();
    region::Seed::scope(&mut domain, |seed, domain| {
        let budget = domain.try_budget(4096, seed).expect("receive budget");
        let (mut conn, first) = Session::try_request(budget).expect("open stream");
        let block = Fields::new(&GET).try_encode().expect("request");
        Session::new(&mut conn)
            .assert_feed(Frame::new(3, &block).try_headers(Boundary::End, Block::More));
        Clock::run(|scope| {
            let start = scope.now();
            let later = start.moment_at(start.into_raw() + Duration::from_millis(4));
            let head = start.moment_at(start.into_raw() + Duration::from_millis(5));
            let due = start.moment_at(start.into_raw() + Duration::from_millis(10));
            let short = Config::new(Phase::Head, Positive::from_millis::<5>());
            let early = short.with(Phase::Total, Positive::from_millis::<10>());
            let late = early.with(Phase::Head, Positive::from_millis::<100>());
            let [
                mut other,
                mut waiting,
                mut shared,
                mut direct,
                mut staged,
                mut tied,
                mut empty,
                mut folded,
                mut full,
            ] = [
                (late, 2),
                (late, 2),
                (late, 2),
                (early, 2),
                (early, 2),
                (early, 2),
                (short, 0),
                (early, 0),
                (early, 0),
            ]
            .map(|(config, slots)| {
                let mut timer =
                    <Config as Policy<'_, _, Critical<'_>>>::try_state(&config, Count::new(slots))
                        .expect("timers");
                assert!(Critical::observe_head(&mut timer, &conn, start) == Change::Changed);
                timer
            });
            assert!(Critical::observe_head(&mut other, &conn, later) == Change::Unchanged);
            assert!(other.transition(first, Transition::Open, start) == Ok(Change::Unchanged));
            assert!(
                tied.transition(first, Transition::AwaitingHead, start) == Ok(Change::Unchanged)
            );

            Session::new(&mut conn).assert_feed(Frame::new(3, &[]).try_continue(Block::End));
            for timer in [&mut waiting, &mut shared] {
                assert!(Critical::observe_head(timer, &conn, later) == Change::Unchanged);
            }
            let Some(Event::Head { stream_id: key, .. }) =
                Session::new(&mut conn).try_event().expect("continued head")
            else {
                panic!("missing head");
            };
            assert!(
                shared.transition(key, Transition::AwaitingHead, start) == Ok(Change::Unchanged)
            );
            assert!(direct.transition(key, Transition::Open, later) == Ok(Change::Changed));
            let error = keyed::Error::OutOfRange { key, capacity: 0 };
            assert!(full.transition(key, Transition::Open, later) == Err(error));
            for (timer, expected) in [
                (&mut waiting, (Change::Unchanged, None)),
                (&mut staged, (Change::Changed, None)),
                (&mut tied, (Change::Unchanged, None)),
                (&mut empty, (Change::Changed, None)),
                (&mut full, (Change::Unchanged, Some(error))),
            ] {
                let mut mode = ();
                let mut turn = Project::new(&mut mode, timer, later);
                turn.transition(key, Transition::Open);
                assert!(turn.finish() == expected);
            }
            let mut mode = ();
            let mut turn = Project::new(&mut mode, &mut folded, later);
            turn.transition(key, Transition::Open);
            turn.transition(key, Transition::Retired);
            assert!(turn.finish() == (Change::Changed, None));
            assert!(empty.deadline().is_none() && folded.deadline().is_none());
            assert!(full.poll_due::<true>(head) == Poll::Expired(Due::Critical));
            assert!(
                tied.poll_due::<true>(head)
                    == Poll::Expired(Due::Exchange {
                        key: first,
                        phase: Phase::Head,
                    })
            );
            assert!(
                other.poll_due::<true>(due)
                    == Poll::Expired(Due::Exchange {
                        key: first,
                        phase: Phase::Total,
                    })
            );
            assert!(other.poll_due::<true>(due) == Poll::Expired(Due::Critical));
            assert!(other.deadline().is_none());
            for timer in [
                &mut waiting,
                &mut shared,
                &mut direct,
                &mut staged,
                &mut tied,
            ] {
                assert!(timer.deadline() == Some(due.into()));
                assert!(
                    timer.poll_due::<true>(due)
                        == Poll::Expired(Due::Exchange {
                            key,
                            phase: Phase::Total,
                        })
                );
                assert!(timer.deadline().is_none());
            }
            assert!(Critical::observe_head(&mut waiting, &conn, due) == Change::Unchanged);
        });
    });
}

#[test]
fn late_timer_after_reuse() {
    Clock::run(|scope| {
        let mut conn = Session::<Plan>::try_get(config::Config {
            stream_capacity: 1,
            ..Default::default()
        })
        .expect("one stream");
        let Some(Event::Head { stream_id: old, .. }) =
            Session::new(&mut conn).try_event().expect("first head")
        else {
            panic!("missing first head");
        };
        let mut timers = <Config as Policy<'_, _, Critical<'_>>>::try_state(
            &Config::new(Phase::Total, Positive::from_secs::<1>()),
            Count::new(1),
        )
        .expect("one timer");
        let now = scope.now();
        assert!(timers.transition(old, Transition::Open, now) == Ok(Change::Changed));
        Session::new(&mut conn).assert_feed(Control::new(1).try_reset(ErrorCode::Cancel));
        assert!(matches!(
            conn.next_event().expect("reset").get(),
            Event::StreamReset { stream_id: id, .. } if *id == old
        ));
        conn.next_event().expect("deferred reset").discard();

        let block = Fields::new(&GET).try_encode().expect("request");
        Session::new(&mut conn)
            .assert_feed(Frame::new(3, &block).try_headers(Boundary::End, Block::End));
        let current = match conn.next_event().expect("replacement").get() {
            Event::Head { stream_id: id, .. } => *id,
            _ => panic!("missing replacement"),
        };
        let at = now.moment_at(timers.deadline().expect("old alarm").into_raw());
        let Poll::Expired(Due::Exchange {
            key,
            phase: Phase::Total,
        }) = timers.poll_due::<true>(at)
        else {
            panic!("missing old expiry");
        };
        assert_eq!(key, old);
        assert!(conn.state().streams().record_at(key).is_none());
        assert!(timers.transition(current, Transition::Open, at) == Ok(Change::Changed));
        assert!(timers.cancel(key) == Change::Unchanged);
        assert!(timers.deadline().is_some());
        conn.egress()
            .respond_key(current, RESPONSE_OK, Boundary::End)
            .expect("replacement still writable");
        conn.next_event().expect("deferred end").discard();
        Session::new(&mut conn)
            .assert_feed(Frame::new(5, &block).try_headers(Boundary::End, Block::End));
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("next request"),
            Some(Event::Head { stream_id: id, .. }) if id.id().into_u32() == 5
        ));
    });
}
