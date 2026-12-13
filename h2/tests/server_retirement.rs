pub mod common;

use common::{
    capacity::RESPONSE_OK,
    hpack::{Fields, GET},
    protocol::{Session, conn::Control, session::Frame},
};
use dope::core::driver::schedule::clock;
use o3::{base::time::Positive, depot::capacity::Count};
use sark_core::{
    deadline::{
        Phase, Poll,
        config::Config,
        control::{Change, State},
        timeline::Transition,
    },
    manifold::stream::Boundary,
};
use sark_h2::{
    conn::{config, event::Event},
    frame::{Block, numbers::ErrorCode},
    server::task::timers::{Due, Policy},
};
use sark_http::field::metadata::block::Plan;

#[test]
fn late_timer_after_reuse() {
    clock::Scope::run(|scope| {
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
        let mut timers = Config::new(Phase::Total, Positive::from_secs::<1>())
            .state(Count::new(1))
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
        }) = timers.poll_due(at)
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
