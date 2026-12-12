pub mod common;
use std::convert::Infallible;

use common::deadline::{Seconds, Slots};
use o3::{
    base::time::Positive,
    depot::{
        arena::slab::key::{Generation, Handle, Parts},
        capacity::Count,
        heap::keyed,
    },
};
use sark_core::deadline::{self, config::Config, timeline};

#[test]
fn exchange_lifetime() {
    let secs_100 = Positive::from_secs::<100>();
    let secs_10 = Positive::from_secs::<10>();
    let secs_5 = Positive::from_secs::<5>();
    let secs_20 = Positive::from_secs::<20>();
    let secs_3 = Positive::from_secs::<3>();
    let config = Config::new(deadline::Phase::Total, secs_100)
        .with(deadline::Phase::Head, secs_10)
        .with(deadline::Phase::BodyIdle, secs_5)
        .with(deadline::Phase::Handler, secs_20)
        .with(deadline::Phase::ResponseAdmission, secs_3);
    let mut timeline = timeline::Timeline::EMPTY;

    let opened = timeline.transition(&config, timeline::Transition::AwaitingHead, Seconds(0));
    assert!((opened) == (deadline::Mutation::Earliest));
    assert!(
        (timeline.next())
            == (Some(timeline::Expiry {
                at: 10,
                phase: deadline::Phase::Head,
            }))
    );

    assert!(
        timeline.transition(&config, timeline::Transition::Open, Seconds(1))
            == deadline::Mutation::Unchanged
    );
    timeline.transition(&config, timeline::Transition::HeadAdmitted, Seconds(1));
    assert!(
        (timeline.next())
            == (Some(timeline::Expiry {
                at: 6,
                phase: deadline::Phase::BodyIdle,
            }))
    );
    assert!(
        (timeline.transition(&config, timeline::Transition::BodyProgress, Seconds(5)))
            == (deadline::Mutation::Contents)
    );
    assert!(timeline.pop_due(6).is_none());
    assert!(
        (timeline.next())
            == (Some(timeline::Expiry {
                at: 10,
                phase: deadline::Phase::BodyIdle,
            }))
    );

    timeline.transition(&config, timeline::Transition::HandlerStarted, Seconds(6));
    timeline.transition(&config, timeline::Transition::InputFinished, Seconds(7));
    timeline.transition(&config, timeline::Transition::ResponseReady, Seconds(8));
    assert!(
        (timeline.next())
            == (Some(timeline::Expiry {
                at: 11,
                phase: deadline::Phase::ResponseAdmission,
            }))
    );
    timeline.transition(&config, timeline::Transition::ResponseCommitted, Seconds(9));
    assert!(
        (timeline.next())
            == (Some(timeline::Expiry {
                at: 100,
                phase: deadline::Phase::Total,
            }))
    );
    timeline.transition(&config, timeline::Transition::Retired, Seconds(9));
    assert!(timeline.is_empty());

    timeline.transition(&config, timeline::Transition::AwaitingHead, Seconds(10));
    timeline.transition(&config, timeline::Transition::InputAdmitted, Seconds(11));
    assert!(
        (timeline.next())
            == (Some(timeline::Expiry {
                at: 110,
                phase: deadline::Phase::Total,
            }))
    );
}

#[test]
fn head_replaces_progress() {
    let config = Config::new(deadline::Phase::BodyIdle, Positive::from_secs::<10>())
        .with(deadline::Phase::Head, Positive::from_secs::<1>());
    let mut timeline = timeline::Timeline::EMPTY;
    timeline.transition(&config, timeline::Transition::HeadAdmitted, Seconds(0));
    timeline.transition(&config, timeline::Transition::BodyProgress, Seconds(1));
    timeline.transition(&config, timeline::Transition::AwaitingHead, Seconds(2));
    assert!(timeline.progress(&config, Seconds(3)) == timeline::Change::Unchanged);
    assert!(
        timeline.pop_due(3)
            == Some(timeline::Expiry {
                at: 3,
                phase: deadline::Phase::Head,
            })
    );
    assert!(timeline.is_empty());
}

#[test]
fn total_precedes_phase() {
    let secs_5 = Positive::from_secs::<5>();
    let config = Config::new(deadline::Phase::Total, secs_5)
        .with(deadline::Phase::Head, secs_5)
        .with(deadline::Phase::Handler, secs_5);
    let mut timeline = timeline::Timeline::EMPTY;
    timeline.transition(&config, timeline::Transition::AwaitingHead, Seconds(0));
    timeline.transition(&config, timeline::Transition::HandlerStarted, Seconds(0));

    assert!(
        (timeline.pop_due(5))
            == (Some(timeline::Expiry {
                at: 5,
                phase: deadline::Phase::Total,
            }))
    );
    assert!(
        (timeline.pop_due(5))
            == (Some(timeline::Expiry {
                at: 5,
                phase: deadline::Phase::Head,
            }))
    );
    assert!(
        (timeline.pop_due(5))
            == (Some(timeline::Expiry {
                at: 5,
                phase: deadline::Phase::Handler,
            }))
    );
}

#[test]
fn resident_generation() {
    let agenda = deadline::Agenda::<_, _>::try_new(Count::new(1));
    let mut agenda = agenda.expect("agenda allocation");
    let first = Slots::key(0);
    assert!(
        deadline::Book::schedule(
            &mut agenda,
            first,
            deadline::Scheduled::expire(11_u64, deadline::Phase::Head),
        ) == Ok(())
    );
    let next = Handle::from_parts(Parts::new(
        0,
        Generation::MIN.checked_add(1).expect("next generation"),
    ));
    assert!(
        deadline::Book::schedule(
            &mut agenda,
            next,
            deadline::Scheduled::expire(13_u64, deadline::Phase::Head),
        ) == Err(keyed::Error::Conflict {
            requested: next,
            current: first,
        })
    );
    assert!(
        deadline::Book::pop_due(&mut agenda, 11)
            == Some(deadline::Expired {
                key: first,
                scheduled: deadline::Scheduled::expire(11, deadline::Phase::Head),
            })
    );
}

#[test]
fn range_error_keeps_domain() {
    let outside = Slots::key(1);

    let item = deadline::Scheduled::expire(11_u64, deadline::Phase::Head);
    let error = keyed::Error::OutOfRange {
        key: outside,
        capacity: 1,
    };
    let exact = deadline::Exact::try_new(Count::new(1));
    let mut exact = exact.expect("exact allocation");
    let agenda = deadline::Agenda::<_, _>::try_new(Count::new(1));
    let mut agenda = agenda.expect("agenda allocation");
    assert!(deadline::Book::schedule(&mut exact, outside, item) == Err(error));
    assert!(deadline::Book::schedule(&mut agenda, outside, item) == Err(error));
}

#[test]
fn defers_due_head() {
    use deadline::Book;

    let key = Slots::key(0);
    let item = deadline::Scheduled::expire(11_u64, deadline::Phase::Head);
    let mut book = deadline::Exact::try_new(Count::new(1)).expect("exact allocation");
    assert!(book.schedule(key, item).is_ok());
    assert!(book.due(10).is_none());
    assert!(book.due(11).is_some());
    assert!(book.pop_due(11) == Some(deadline::Expired { key, scheduled: item }));
}

#[test]
fn replace_preserves_lanes() {
    let key = Slots::key(0);
    let mut agenda =
        deadline::Agenda::<_, _, Infallible>::try_new(Count::new(1)).expect("agenda allocation");
    for (previous, phase) in [
        (deadline::Phase::Head, deadline::Phase::BodyIdle),
        (deadline::Phase::Handler, deadline::Phase::ResponseAdmission),
    ] {
        let old = deadline::Scheduled::expire(10_u64, previous);
        let total = deadline::Scheduled::expire(15, deadline::Phase::Total);
        let next = deadline::Scheduled::expire(20, phase);
        assert!(deadline::Book::schedule(&mut agenda, key, old).is_ok());
        assert!(deadline::Book::schedule(&mut agenda, key, total).is_ok());
        assert!(deadline::Book::schedule(&mut agenda, key, next) == Ok(()));
        assert!(deadline::Book::pop_due(&mut agenda, 10).is_none());
        for item in [total, next] {
            assert!(
                deadline::Book::pop_due(&mut agenda, item.at)
                    == Some(deadline::Expired {
                        key,
                        scheduled: item
                    })
            );
        }
        assert!(deadline::Book::is_empty(&agenda));
    }
}

#[test]
fn wake_follows_expiry() {
    let key = Slots::key(0);
    let mut agenda = deadline::Agenda::try_new(Count::new(1)).expect("agenda allocation");
    let items = [
        deadline::Scheduled::expire(10_u64, deadline::Phase::Total),
        deadline::Scheduled::expire(10, deadline::Phase::Handler),
        deadline::Scheduled::wake(10, deadline::WakeReason::DeferredOutput),
    ];
    for item in items.into_iter().rev() {
        assert!(deadline::Book::schedule(&mut agenda, key, item).is_ok());
    }
    for item in items {
        assert!(
            deadline::Book::pop_due(&mut agenda, 10)
                == Some(deadline::Expired {
                    key,
                    scheduled: item
                })
        );
    }
}

#[test]
fn cancel_tracks_minimum() {
    use deadline::{Book, Mutation, Phase, Scheduled};

    let [first, second] = [0, 1].map(Slots::key);
    let mut agenda = deadline::Agenda::<_, u64>::try_new(Count::new(2)).expect("agenda allocation");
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
    use deadline::{Book, Phase, Scheduled, WakeReason};
    use timeline::Transition;

    let key = Slots::key(0);
    let mut agenda = deadline::Agenda::try_new(Count::new(1)).expect("agenda allocation");
    let config = Config::new(Phase::Total, Positive::from_secs::<10>())
        .with(Phase::BodyIdle, Positive::from_secs::<5>())
        .with(Phase::Handler, Positive::from_secs::<5>())
        .with(Phase::ResponseAdmission, Positive::from_secs::<20>());
    for (step, now, expected) in [
        (Transition::Open, 0, Some((10, Phase::Total))),
        (Transition::HeadAdmitted, 0, Some((5, Phase::BodyIdle))),
        (Transition::BodyProgress, 1, Some((5, Phase::BodyIdle))),
        (Transition::HandlerStarted, 1, Some((5, Phase::BodyIdle))),
        (Transition::InputFinished, 1, Some((6, Phase::Handler))),
        (Transition::ResponseReady, 1, Some((10, Phase::Total))),
        (Transition::ResponseCommitted, 1, Some((10, Phase::Total))),
        (Transition::Open, 1, Some((10, Phase::Total))),
        (Transition::Retired, 1, None),
        (Transition::InputAdmitted, 1, None),
        (Transition::Open, 2, Some((12, Phase::Total))),
        (Transition::Retired, 2, None),
    ] {
        assert!(agenda.transition(key, &config, step, Seconds(now)).is_ok());
        assert!(agenda.peek() == expected.map(|(at, phase)| (key, Scheduled::expire(at, phase))));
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
    use deadline::{Book, Poll};

    let [first, second, due] = [0, 1, 2].map(Slots::key);
    let keys = [first, second];
    let mut agenda = deadline::Agenda::<_, _>::try_new(Count::new(3)).expect("agenda allocation");
    let config = Config::new(deadline::Phase::BodyIdle, Positive::from_secs::<5>());
    for key in keys {
        assert!(
            agenda
                .transition(key, &config, timeline::Transition::HeadAdmitted, Seconds(0))
                .is_ok()
        );
        assert!(
            agenda
                .transition(key, &config, timeline::Transition::BodyProgress, Seconds(3))
                .is_ok()
        );
    }
    let total = deadline::Scheduled::expire(6, deadline::Phase::Total);
    assert!(agenda.schedule(due, total).is_ok());

    assert!(agenda.poll_due(6) == Poll::Renewed);
    assert!(agenda.peek().is_some_and(|(_, item)| item.at == 5));
    assert!(agenda.poll_due(6) == Poll::Renewed);
    assert!(
        agenda.poll_due(6)
            == Poll::Expired(deadline::Expired {
                key: due,
                scheduled: total,
            })
    );
    assert!(agenda.poll_due(6) == Poll::Idle);

    let mut left = keys.to_vec();
    for _ in keys {
        match agenda.poll_due(8) {
            Poll::Expired(expired) => {
                let len = left.len();
                left.retain(|key| *key != expired.key);
                assert_eq!(left.len() + 1, len);
            }
            actual => assert!(matches!(actual, Poll::Expired(_))),
        }
    }
    assert!(agenda.is_empty());
}
