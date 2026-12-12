pub mod common;

use std::time::Duration;

use common::deadline::Slots;
use dope_core::driver::schedule::clock;
use o3::{
    base::time::Positive,
    depot::{arena::slab::key::Handle, capacity::Count},
};
use sark_core::deadline::{
    Phase, Poll,
    config::Config,
    control::{Change, Disabled, Due, Policy, Project, State, Transitions},
    timeline::Transition,
};

fn config() -> Config {
    Config::new(Phase::Total, Positive::from_secs::<100>())
        .with(Phase::Head, Positive::from_secs::<10>())
        .with(Phase::BodyIdle, Positive::from_secs::<5>())
        .with(Phase::Handler, Positive::from_secs::<20>())
}

fn at<'d>(origin: clock::Moment<'d>, secs: u64) -> clock::Moment<'d> {
    origin.moment_at(origin.into_raw() + Duration::from_secs(secs))
}

#[test]
fn rearm_reports_change() {
    clock::Scope::run(|scope| {
        let origin = scope.now();
        let key = Slots::key(0);
        let mut state = Policy::try_state(&config(), Count::new(1)).expect("control allocation");
        assert!(state.deadline().is_none());
        assert!(state.transition(key, Transition::AwaitingHead, origin) == Ok(Change::Changed));
        assert!(state.deadline() == Some(at(origin, 10).into()));
        assert!(
            state.transition(key, Transition::HeadAdmitted, at(origin, 1)) == Ok(Change::Changed)
        );
        assert!(state.deadline() == Some(at(origin, 6).into()));
        assert!(
            state.transition(key, Transition::BodyProgress, at(origin, 5)) == Ok(Change::Unchanged)
        );
        assert!(state.poll_due(at(origin, 6)) == Poll::Renewed);
        assert!(state.deadline() == Some(at(origin, 10).into()));
        assert!(
            state.transition(key, Transition::InputFinished, at(origin, 7)) == Ok(Change::Changed)
        );
        assert!(state.deadline() == Some(at(origin, 100).into()));
        assert!(state.cancel(key) == Change::Changed);
        assert!(state.deadline().is_none());
    });
}

#[test]
fn total_survives_open() {
    clock::Scope::run(|scope| {
        let origin = scope.now();
        let key = Slots::key(0);
        let mut state = Policy::try_state(&config(), Count::new(1)).expect("control allocation");
        assert!(state.set_total(key, at(origin, 3).into()) == Ok(()));
        assert!(state.transition(key, Transition::Open, at(origin, 1)) == Ok(Change::Unchanged));
        assert!(state.deadline() == Some(at(origin, 3).into()));
        assert!(
            state.poll_due(at(origin, 3))
                == Poll::Expired(Due {
                    key,
                    phase: Phase::Total,
                })
        );
    });
}

#[test]
fn project_folds_open() {
    clock::Scope::run(|scope| {
        let origin = scope.now();
        let [key, retired] = [0, 1].map(Slots::key);
        let steps = [
            Transition::Open,
            Transition::HeadAdmitted,
            Transition::InputFinished,
            Transition::HandlerStarted,
        ];
        let mut direct = Policy::try_state(&config(), Count::new(1)).expect("control allocation");
        for step in steps {
            assert!(direct.transition(key, step, origin).is_ok());
        }
        let mut folded = Policy::try_state(&config(), Count::new(2)).expect("control allocation");
        let mut mode = ();
        let mut project = Project::new(&mut mode, &mut folded, origin);
        for step in steps {
            project.transition(key, step);
        }
        project.transition(retired, Transition::Open);
        project.transition(retired, Transition::Retired);
        assert!(project.finish() == (Change::Changed, None));
        assert!(folded.deadline() == Some(at(origin, 20).into()));
        assert!(folded.deadline() == direct.deadline());
        assert!(folded.cancel(retired) == Change::Unchanged);
        assert!(folded.cancel(key) == Change::Changed);
        assert!(folded.deadline().is_none());
    });
}

#[test]
fn disabled_is_inert() {
    clock::Scope::run(|scope| {
        let origin = scope.now();
        let key = Slots::key(0);
        let Ok(mut state) =
            <Disabled as Policy<'_, Handle<Slots>>>::try_state(&Disabled, Count::new(1))
        else {
            panic!("disabled state");
        };
        assert!(state.transition(key, Transition::AwaitingHead, origin) == Ok(Change::Unchanged));
        assert!(state.set_total(key, origin.into()) == Ok(()));
        assert!(State::<Handle<Slots>>::deadline(&state).is_none());
        assert!(State::<Handle<Slots>>::poll_due(&mut state, at(origin, 200)) == Poll::Idle);
        let mut mode = ();
        let mut project = Project::new(&mut mode, &mut state, origin);
        project.transition(key, Transition::AwaitingHead);
        assert!(project.poll_due() == Poll::Idle);
        assert!(project.finish() == (Change::Unchanged, None));
    });
}

#[test]
fn ties_expire_by_key() {
    clock::Scope::run(|scope| {
        let origin = scope.now();
        let [first, second] = [0, 1].map(Slots::key);
        let mut state = Policy::try_state(&config(), Count::new(2)).expect("control allocation");
        assert!(state.transition(second, Transition::AwaitingHead, origin) == Ok(Change::Changed));
        assert!(state.transition(first, Transition::AwaitingHead, origin) == Ok(Change::Unchanged));
        let due = |key| {
            Poll::Expired(Due {
                key,
                phase: Phase::Head,
            })
        };
        let now = at(origin, 10);
        assert!(state.poll_due(now) == due(first));
        assert!(state.poll_due(now) == due(second));
        assert!(state.poll_due(now) == Poll::Idle);
        assert!(state.deadline() == Some(at(origin, 100).into()));
    });
}
