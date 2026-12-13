use crate::common::deadline::{HANDLED, Slots};
use dope_test::setup::Clock;
use o3::{
    base::time::Positive,
    buffer::hold,
    depot::{arena::slab::key::Handle, capacity::Count, heap::keyed},
};
use sark_core::life::{self, exchange, mode};
use sark_core::manifold::deadline::{
    Phase, Poll,
    config::Config,
    control::{Change, Disabled, Due, Policy, Project, State, Transitions},
    timeline::Transition,
};

#[test]
fn physical_expiry() {
    use crate::common::deadline::CONFIG;
    use o3::depot::map;
    use sark_core::manifold::schedule::{Records, seat::exchange::Streams};

    Clock::run(|scope| {
        let now = scope.now();
        let key = Slots::key(2);
        let rows =
            Records::<_, _, 2, _>::try_new(map::Plan::fixed::<3>(), Count::new(1)).expect("rows");
        let mut streams = Streams::try_attach(rows, &CONFIG).expect("clock");
        let Ok(map::Entry::Vacant(free)) = streams.select(key) else {
            unreachable!("free")
        };
        free.insert(1, Some(now)).retire();
        streams.flush(now);
        assert!(streams.deadline().is_none());
        let Ok(map::Entry::Vacant(free)) = streams.select(key) else {
            unreachable!("live")
        };
        free.insert(2, Some(now));
        streams.flush(now);
        assert!(streams.deadline() == Some(Slots::at(now, 10).into()));
        let mut row = streams.occupied(key).expect("head");
        row.transition(Transition::HeadAdmitted, Slots::at(now, 1));
        row.transition(Transition::BodyProgress, Slots::at(now, 3));
        assert!(matches!(streams.due(Slots::at(now, 6)), Poll::Renewed));
        let Poll::Expired((row, Phase::BodyIdle)) = streams.due(Slots::at(now, 8)) else {
            unreachable!("due")
        };
        assert!(row.key() == key && *row.get() == 2);
        assert!(streams.deadline().is_none());
        assert_eq!(streams.occupied(key).expect("retained").remove(), 2);
    });
}

#[test]
fn rearm_reports_change() {
    Clock::run(|scope| {
        let origin = scope.now();
        let key = Slots::key(0);
        let mut state = Slots::try_state(1).expect("control allocation");
        assert!(state.deadline().is_none());
        assert!(state.transition(key, Transition::AwaitingHead, origin) == Ok(Change::Changed));
        assert!(state.deadline() == Some(Slots::at(origin, 10).into()));
        assert!(
            state.transition(key, Transition::HeadAdmitted, Slots::at(origin, 1))
                == Ok(Change::Changed)
        );
        assert!(state.deadline() == Some(Slots::at(origin, 6).into()));
        assert!(
            state.transition(key, Transition::BodyProgress, Slots::at(origin, 5))
                == Ok(Change::Unchanged)
        );
        assert!(state.poll_due::<false>(Slots::at(origin, 6)) == Poll::Renewed);
        assert!(state.deadline() == Some(Slots::at(origin, 10).into()));
        assert!(
            state.transition(key, Transition::InputFinished, Slots::at(origin, 7))
                == Ok(Change::Changed)
        );
        assert!(state.deadline() == Some(Slots::at(origin, 100).into()));
        assert!(state.cancel(key) == Change::Changed);
        assert!(state.deadline().is_none());
    });
}

#[test]
fn total_survives_open() {
    Clock::run(|scope| {
        let origin = scope.now();
        let key = Slots::key(0);
        let config = Config::new(Phase::Total, Positive::from_secs::<3>());
        let mut state = <Config as Policy<'_, Handle<Slots>>>::try_state(&config, Count::new(1))
            .expect("control allocation");
        let total = Slots::at(origin, 3);
        assert!(state.transition(key, Transition::AwaitingHead, origin) == Ok(Change::Changed));
        assert!(
            state.transition(key, Transition::Open, Slots::at(origin, 1)) == Ok(Change::Unchanged)
        );
        assert!(state.deadline() == Some(total.into()));
        assert!(
            state.poll_due::<false>(total)
                == Poll::Expired(Due {
                    key,
                    phase: Phase::Total,
                })
        );
    });
}

#[test]
fn project_folds_open() {
    Clock::run(|scope| {
        let origin = scope.now();
        let [key, retired] = [0, 1].map(Slots::key);
        let mut direct = Slots::try_state(1).expect("direct state");
        let mut folded = Slots::try_state(2).expect("projected state");
        let mut mode = ();
        let mut project = Project::new(&mut mode, &mut folded, origin);
        for step in HANDLED {
            assert!(direct.transition(key, step, origin).is_ok());
            project.transition(key, step);
        }
        project.transition(retired, Transition::Open);
        project.transition(retired, Transition::Retired);
        assert!(project.finish() == (Change::Changed, None));
        assert!(folded.deadline() == Some(Slots::at(origin, 20).into()));
        assert!(folded.deadline() == direct.deadline());
        assert!(folded.cancel(retired) == Change::Unchanged);
        assert!(folded.cancel(key) == Change::Changed);
        assert!(folded.deadline().is_none());
    });
}

#[test]
fn staged_minimum() {
    Clock::run(|scope| {
        let now = scope.now();
        let [first, second] = [0, 1].map(Slots::key);
        let mut state = Slots::try_state(2).expect("control allocation");
        let mut mode = ();
        assert!(state.transition(first, Transition::AwaitingHead, now) == Ok(Change::Changed));
        for (key, change) in [(second, Change::Unchanged), (first, Change::Changed)] {
            let mut project = Project::new(&mut mode, &mut state, now);
            project.transition(key, Transition::Open);
            project.transition(key, Transition::HandlerStarted);
            assert!(project.finish() == (change, None));
        }
        assert!(state.deadline() == Some(Slots::at(now, 20).into()));
    });
}

#[test]
fn ending_skips_commit() {
    Clock::run(|scope| {
        let origin = scope.now();
        let key = Slots::key(0);
        let mut state = Slots::try_state(1).expect("control allocation");
        let mut quiet = mode::Disabled(());
        let mut project = Project::new(&mut quiet, &mut state, origin);
        for step in HANDLED {
            project.transition(key, step);
        }
        project.transition(key, Transition::ResponseReady);
        let call = exchange::Id::new((), key);
        life::Mode::ending(
            &mut project,
            call,
            hold::Charge::default(),
            hold::Charge::default(),
        );
        call.retire(&mut project, life::Outcome::Completed);
        assert!(project.finish() == (Change::Unchanged, None));
        assert!(state.deadline().is_none());
    });
}

#[test]
fn empty_draft_skips_key() {
    Clock::run(|scope| {
        let now = scope.now();
        let key = Slots::key(1);
        let config = Config::new(Phase::Handler, Positive::from_secs::<1>());
        let mut state = <Config as Policy<'_, Handle<Slots>>>::try_state(&config, Count::new(1))
            .expect("control allocation");
        let mut mode = ();
        let mut project = Project::new(&mut mode, &mut state, now);
        project.transition(key, Transition::Open);
        assert!(project.finish() == (Change::Unchanged, None));

        let error = keyed::Error::OutOfRange { key, capacity: 1 };
        let mut project = Project::new(&mut mode, &mut state, now);
        project.transition(key, Transition::Open);
        project.transition(key, Transition::HandlerStarted);
        assert!(project.finish() == (Change::Unchanged, Some(error)));
        assert!(state.transition(key, Transition::HandlerStarted, now) == Err(error));
        assert!(state.deadline().is_none());
    });
}

#[test]
fn closed_head_keeps_work() {
    Clock::run(|scope| {
        let now = scope.now();
        let key = Slots::key(0);
        let mut state = Slots::try_state(1).expect("control allocation");
        let mut mode = ();
        let mut project = Project::new(&mut mode, &mut state, now);
        project.transition(key, Transition::Open);
        project.transition(key, Transition::HeadAdmitted);
        project.transition(key, Transition::InputFinished);
        project.transition(key, Transition::HandlerStarted);
        assert!(project.finish() == (Change::Changed, None));
        assert!(
            state.poll_due::<false>(Slots::at(now, 20))
                == Poll::Expired(Due {
                    key,
                    phase: Phase::Handler,
                })
        );
        assert!(state.deadline() == Some(Slots::at(now, 100).into()));
    });
}

#[test]
fn disabled_is_inert() {
    Clock::run(|scope| {
        let origin = scope.now();
        let key = Slots::key(0);
        let Ok(mut state) =
            <Disabled as Policy<'_, Handle<Slots>>>::try_state(&Disabled, Count::new(1))
        else {
            panic!("disabled state");
        };
        assert!(state.transition(key, Transition::AwaitingHead, origin) == Ok(Change::Unchanged));
        assert!(State::<Handle<Slots>>::deadline(&state).is_none());
        assert!(
            State::<Handle<Slots>>::poll_due::<false>(&mut state, Slots::at(origin, 200))
                == Poll::Idle
        );
        let mut mode = ();
        let mut project = Project::new(&mut mode, &mut state, origin);
        project.transition(key, Transition::AwaitingHead);
        assert!(project.poll_expiry() == Poll::Idle);
        assert!(project.finish() == (Change::Unchanged, None));
    });
}

#[test]
fn ties_expire_by_key() {
    Clock::run(|scope| {
        let origin = scope.now();
        let [first, second] = [0, 1].map(Slots::key);
        let mut state = Slots::try_state(2).expect("control allocation");
        assert!(state.transition(second, Transition::AwaitingHead, origin) == Ok(Change::Changed));
        assert!(state.transition(first, Transition::AwaitingHead, origin) == Ok(Change::Unchanged));
        let now = Slots::at(origin, 10);
        for key in [first, second] {
            let due = Due {
                key,
                phase: Phase::Head,
            };
            assert!(state.poll_due::<false>(now) == Poll::Expired(due));
        }
        assert!(state.poll_due::<false>(now) == Poll::Idle);
        assert!(state.deadline() == Some(Slots::at(origin, 100).into()));
    });
}
