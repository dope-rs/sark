use std::convert::Infallible;

use crate::common::deadline::{CONFIG, Seconds, Slots};
use o3::{
    base::time::Positive,
    depot::{
        arena::slab::key::{Generation, Handle, Parts},
        capacity::Count,
        heap::keyed,
    },
};
use sark_core::manifold::deadline::{
    Agenda, Book, Exact, Expired, Mutation, Phase, Poll, Scheduled, WakeReason,
    config::Config,
    timeline::{Change, Expiry, Timeline, Transition},
};

#[test]
fn exchange_lifetime() {
    use Transition::*;
    let config = CONFIG.with(Phase::ResponseAdmission, Positive::from_secs::<3>());
    let mut timeline = Timeline::EMPTY;
    let expiry = |at, phase| Some(Expiry { at, phase });
    let opened = timeline.transition(&config, AwaitingHead, Seconds(0));
    assert!(opened == Mutation::Earliest);
    assert!(timeline.next() == expiry(10, Phase::Head));
    assert!(timeline.transition(&config, Open, Seconds(1)) == Mutation::Unchanged);
    timeline.transition(&config, HeadAdmitted, Seconds(1));
    assert!(timeline.next() == expiry(6, Phase::BodyIdle));
    let progress = timeline.transition(&config, BodyProgress, Seconds(5));
    assert!(progress == Mutation::Contents);
    assert!(timeline.pop_due(6).is_none());
    assert!(timeline.next() == expiry(10, Phase::BodyIdle));

    timeline.transition(&config, HandlerStarted, Seconds(6));
    timeline.transition(&config, InputFinished, Seconds(7));
    timeline.transition(&config, ResponseReady, Seconds(8));
    assert!(timeline.next() == expiry(11, Phase::ResponseAdmission));
    timeline.transition(&config, ResponseCommitted, Seconds(9));
    assert!(timeline.next() == expiry(100, Phase::Total));
    timeline.transition(&config, Retired, Seconds(9));
    assert!(timeline.is_empty());

    timeline.transition(&config, AwaitingHead, Seconds(10));
    timeline.transition(&config, InputAdmitted, Seconds(11));
    assert!(timeline.next() == expiry(110, Phase::Total));
}

#[test]
fn head_replaces_progress() {
    let config = Config::new(Phase::BodyIdle, Positive::from_secs::<10>())
        .with(Phase::Head, Positive::from_secs::<1>());
    let mut timeline = Timeline::EMPTY;
    timeline.transition(&config, Transition::HeadAdmitted, Seconds(0));
    timeline.transition(&config, Transition::BodyProgress, Seconds(1));
    timeline.transition(&config, Transition::AwaitingHead, Seconds(2));
    assert!(timeline.progress(&config, Seconds(3)) == Change::Unchanged);
    assert!(
        timeline.pop_due(3)
            == Some(Expiry {
                at: 3,
                phase: Phase::Head,
            })
    );
    assert!(timeline.is_empty());
}

#[test]
fn total_precedes_phase() {
    let secs_5 = Positive::from_secs::<5>();
    let config = Config::new(Phase::Total, secs_5)
        .with(Phase::Head, secs_5)
        .with(Phase::Handler, secs_5);
    let mut timeline = Timeline::EMPTY;
    timeline.transition(&config, Transition::AwaitingHead, Seconds(0));
    timeline.transition(&config, Transition::HandlerStarted, Seconds(0));
    for phase in [Phase::Total, Phase::Head, Phase::Handler] {
        assert!(timeline.pop_due(5) == Some(Expiry { at: 5, phase }));
    }
}

#[test]
fn book_admission() {
    let [key, outside] = [0, 1].map(Slots::key);
    let item = Scheduled::expire(11_u64, Phase::Head);
    let error = keyed::Error::OutOfRange {
        key: outside,
        capacity: 1,
    };
    let mut exact = Exact::try_new(Count::new(1)).expect("exact allocation");
    let mut agenda = Agenda::<_, _>::try_new(Count::new(1)).expect("agenda allocation");
    assert!(exact.schedule(outside, item) == Err(error));
    assert!(agenda.schedule(outside, item) == Err(error));
    assert!(exact.schedule(key, item).is_ok());
    assert!(agenda.schedule(key, item).is_ok());
    assert!(exact.due(10).is_none());
    assert!(exact.due(11).is_some());
    let next = Handle::from_parts(Parts::new(
        0,
        Generation::MIN.checked_add(1).expect("next generation"),
    ));
    assert!(
        agenda.schedule(next, Scheduled::expire(13, Phase::Head))
            == Err(keyed::Error::Conflict {
                requested: next,
                current: key,
            })
    );
    let expired = Some(Expired {
        key,
        scheduled: item,
    });
    assert!(exact.pop_due(11) == expired);
    assert!(agenda.pop_due(11) == expired);
}

#[test]
fn replace_preserves_lanes() {
    let key = Slots::key(0);
    let mut agenda = Agenda::<_, _, Infallible>::try_new(Count::new(1)).expect("agenda allocation");
    for (previous, phase) in [
        (Phase::Head, Phase::BodyIdle),
        (Phase::Handler, Phase::ResponseAdmission),
    ] {
        let old = Scheduled::expire(10_u64, previous);
        let total = Scheduled::expire(15, Phase::Total);
        let next = Scheduled::expire(20, phase);
        for item in [old, total, next] {
            assert!(agenda.schedule(key, item).is_ok());
        }
        assert!(agenda.pop_due(10).is_none());
        for item in [total, next] {
            let due = Expired {
                key,
                scheduled: item,
            };
            assert!(agenda.pop_due(item.at) == Some(due));
        }
        assert!(agenda.is_empty());
    }
}

#[test]
fn wake_follows_expiry() {
    let key = Slots::key(0);
    let mut agenda = Agenda::try_new(Count::new(1)).expect("agenda allocation");
    let items = [
        Scheduled::expire(10_u64, Phase::Total),
        Scheduled::expire(10, Phase::Handler),
        Scheduled::wake(10, WakeReason::DeferredOutput),
    ];
    for item in items.into_iter().rev() {
        assert!(agenda.schedule(key, item).is_ok());
    }
    for item in items {
        let due = Expired {
            key,
            scheduled: item,
        };
        assert!(agenda.pop_due(10) == Some(due));
    }
}

#[test]
fn cancel_tracks_minimum() {
    let [first, second] = [0, 1].map(Slots::key);
    let mut agenda = Agenda::<_, u64>::try_new(Count::new(2)).expect("agenda allocation");
    let total = Scheduled::expire(10, Phase::Total);
    let handler = Scheduled::expire(20, Phase::Handler);
    let peer = Scheduled::expire(15, Phase::Head);
    for (key, item) in [(first, total), (first, handler), (second, peer)] {
        assert!(agenda.schedule(key, item).is_ok());
    }
    assert!(agenda.cancel_one(first, handler.action) == Mutation::Contents);
    assert!(agenda.peek() == Some((first, total)));
    assert!(agenda.schedule(first, handler).is_ok());
    assert!(agenda.cancel_one(first, total.action) == Mutation::Earliest);
    assert!(agenda.peek() == Some((second, peer)));
    assert!(agenda.cancel_one(first, handler.action) == Mutation::Contents);
}

#[test]
fn transition_keeps_min() {
    let key = Slots::key(0);
    let mut agenda = Agenda::try_new(Count::new(1)).expect("agenda allocation");
    let config = Config::new(Phase::Total, Positive::from_secs::<10>())
        .with(Phase::BodyIdle, Positive::from_secs::<5>())
        .with(Phase::Handler, Positive::from_secs::<5>())
        .with(Phase::ResponseAdmission, Positive::from_secs::<20>());
    let total = Some((key, Scheduled::expire(10, Phase::Total)));
    let idle = Some((key, Scheduled::expire(5, Phase::BodyIdle)));
    let handler = Some((key, Scheduled::expire(6, Phase::Handler)));
    let reopened = Some((key, Scheduled::expire(12, Phase::Total)));
    for (step, now, expected) in [
        (Transition::Open, 0, total),
        (Transition::HeadAdmitted, 0, idle),
        (Transition::BodyProgress, 1, idle),
        (Transition::HandlerStarted, 1, idle),
        (Transition::InputFinished, 1, handler),
        (Transition::ResponseReady, 1, total),
        (Transition::ResponseCommitted, 1, total),
        (Transition::Open, 1, total),
        (Transition::Retired, 1, None),
        (Transition::InputAdmitted, 1, None),
        (Transition::Open, 2, reopened),
        (Transition::Retired, 2, None),
    ] {
        assert!(agenda.transition(key, &config, step, Seconds(now)).is_ok());
        assert!(agenda.peek() == expected);
    }
    assert!(
        agenda
            .schedule(key, Scheduled::wake(1, WakeReason::DeferredOutput))
            .is_ok()
    );
    assert!(
        agenda
            .transition(key, &config, Transition::Retired, Seconds(0))
            .is_ok()
    );
    assert!(agenda.is_empty());
}

#[test]
fn poll_bounds_renewals() {
    let [first, second, due] = [0, 1, 2].map(Slots::key);
    let keys = [first, second];
    let mut agenda = Agenda::<_, _>::try_new(Count::new(3)).expect("agenda allocation");
    let config = Config::new(Phase::BodyIdle, Positive::from_secs::<5>());
    for key in keys {
        for (step, now) in [(Transition::HeadAdmitted, 0), (Transition::BodyProgress, 3)] {
            assert!(agenda.transition(key, &config, step, Seconds(now)).is_ok());
        }
    }
    let total = Scheduled::expire(6, Phase::Total);
    assert!(agenda.schedule(due, total).is_ok());

    assert!(agenda.poll_due(6) == Poll::Renewed);
    assert!(agenda.peek().is_some_and(|(_, item)| item.at == 5));
    assert!(agenda.poll_due(6) == Poll::Renewed);
    assert!(
        agenda.poll_due(6)
            == Poll::Expired(Expired {
                key: due,
                scheduled: total,
            })
    );
    assert!(agenda.poll_due(6) == Poll::Idle);

    assert!(matches!(
        (agenda.poll_due(8), agenda.poll_due(8)),
        (Poll::Expired(a), Poll::Expired(b)) if [a.key, b.key] == keys || [b.key, a.key] == keys
    ));
    assert!(agenda.is_empty());
}
