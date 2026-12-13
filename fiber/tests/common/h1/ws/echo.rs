use std::{cell::Cell, net::SocketAddr, ops::ControlFlow};

use dope_test::{
    alloc::{Activity, Tracker},
    harness::{observe::VecCellExt as _, server::Pair},
};
use sark_ws::{
    frame,
    server::{Error, Message, Single, app::Sink},
};

use crate::common::h1::ws::{FRAME, Failure, Plan, Probe, State};

#[derive(Clone, Copy)]
pub struct Echo<'a> {
    calls: &'a Cell<usize>,
    repeat: Option<&'a [u8]>,
    stop: bool,
    activity: &'a Cell<Option<Activity>>,
    failures: &'a Cell<Vec<Error>>,
}

impl Sink for Echo<'_> {
    type Capacity = frame::Plan;

    fn capacity(&self, payload: usize) -> Result<frame::Plan, Error> {
        let length = self.repeat.map_or(payload, <[u8]>::len);
        Ok(frame::Plan::new(0x2, true, length, false)?)
    }

    fn message(&self, message: Message<'_>, out: Single<'_>) -> Result<ControlFlow<()>, Error> {
        self.calls.set(self.calls.get() + 1);
        let (result, activity) =
            Tracker::activity(|| out.try_send(self.repeat.map_or(message, Message::Binary)));
        if activity != Activity::default() {
            self.activity.set(Some(activity));
        }
        result?;
        Ok(if self.stop {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        })
    }

    fn failed(&self, error: Error) {
        self.failures.push(error);
    }
}

#[derive(Default)]
pub struct Outcome {
    pub calls: usize,
    pub failures: Vec<Error>,
    pub probe: Probe,
    pub allocated: Option<Activity>,
}

pub struct Scenario<'a> {
    pub plan: Plan,
    pub repeat: Option<&'a [u8]>,
    pub stop: bool,
    pub message: usize,
}

impl Default for Scenario<'_> {
    fn default() -> Self {
        Self {
            plan: Plan::default(),
            repeat: None,
            stop: false,
            message: FRAME,
        }
    }
}

impl Scenario<'_> {
    pub fn try_run(
        self,
        client: impl FnOnce(SocketAddr) -> Result<(), Failure>,
    ) -> Result<Outcome, Failure> {
        let mut outcome = Outcome::default();
        Pair::bind()
            .map_err(Failure::Bind)?
            .check(
                |context, bound| {
                    let state = State {
                        sink: Echo {
                            calls: Cell::from_mut(&mut outcome.calls),
                            repeat: self.repeat,
                            stop: self.stop,
                            activity: Cell::from_mut(&mut outcome.allocated),
                            failures: Cell::from_mut(&mut outcome.failures),
                        },
                        message: self.message,
                    };
                    self.plan
                        .try_serve(context, bound, &state, &mut outcome.probe)
                },
                client,
                |result| std::assert_matches!(result, Ok(())),
            )
            .map_err(Failure::Run)??;
        Ok(outcome)
    }
}

impl Echo<'_> {
    pub fn try_run(
        expected: usize,
        repeat: Option<&[u8]>,
        limit: Option<usize>,
        client: impl FnOnce(SocketAddr) -> Result<(), Failure>,
    ) -> Result<(), Failure> {
        let seen = Scenario {
            repeat,
            message: limit.unwrap_or(FRAME),
            ..Default::default()
        }
        .try_run(client)?;
        let odd = seen.failures.iter().find(|error| {
            !matches!(error, Error::Frame(cause)
                if matches!(cause.close_code(), 1002 | 1007 | 1009))
        });
        assert!(odd.is_none(), "handler failure: {odd:?}");
        assert!(seen.allocated.is_none(), "reply allocation");
        assert_eq!(seen.calls, expected);
        Ok(())
    }
}
