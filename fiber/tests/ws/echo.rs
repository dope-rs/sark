use std::{cell::Cell, convert::Infallible, net::SocketAddr, ops::ControlFlow, sync::mpsc};

use dope_test::{
    alloc::{Activity, Tracker},
    harness::{observe::VecCellExt as _, server::Pair},
};
use sark_ws::{
    frame,
    server::{Error, Message, Single, app::Sink},
};

use crate::ws::{FRAME, Plan, Probe, Seen, State};

#[derive(Clone, Copy)]
pub struct Echo<'a> {
    pub calls: &'a Cell<usize>,
    pub repeat: Option<&'a [u8]>,
    pub stop: bool,
    pub activity: &'a dyn Fn(Activity),
    pub failed: &'a dyn Fn(Error),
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
        (self.activity)(activity);
        result?;
        Ok(if self.stop {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        })
    }

    fn failed(&self, error: Error) {
        (self.failed)(error);
    }
}

pub struct Outcome {
    pub calls: usize,
    pub failures: Vec<Error>,
    pub diagnostics: Vec<String>,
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
    pub fn run<R>(
        self,
        signal: Option<mpsc::Sender<Seen>>,
        check: impl FnOnce(Outcome) + Send,
        client: impl FnOnce(SocketAddr) -> R,
    ) -> R {
        Pair::bind()
            .expect("listener")
            .run(
                move |context, bound| {
                    let calls = Cell::new(0);
                    let failures = Cell::new(Vec::new());
                    let notes = Cell::new(Vec::new());
                    let alloc = Cell::new(None);
                    let seen = |fact| {
                        if let Some(signal) = &signal {
                            let _ = signal.send(fact);
                        }
                    };
                    let state = State {
                        sink: Echo {
                            calls: &calls,
                            repeat: self.repeat,
                            stop: self.stop,
                            activity: &|usage| {
                                if usage != Activity::default() {
                                    alloc.set(Some(usage));
                                }
                            },
                            failed: &|error| {
                                failures.push(error);
                                seen(Seen::Failed);
                            },
                        },
                        message: self.message,
                    };
                    self.plan.serve(
                        context,
                        bound,
                        &state,
                        Probe {
                            diagnostics: &notes,
                            seen: &seen,
                        },
                    );
                    check(Outcome {
                        calls: calls.get(),
                        failures: failures.into_inner(),
                        diagnostics: notes.into_inner(),
                        allocated: alloc.take(),
                    });
                    Ok::<(), Infallible>(())
                },
                client,
            )
            .expect("echo server")
    }
}

impl Echo<'_> {
    pub fn run(
        expected: usize,
        repeat: Option<&[u8]>,
        limit: Option<usize>,
        client: impl FnOnce(SocketAddr),
    ) {
        Scenario {
            repeat,
            message: limit.unwrap_or(FRAME),
            ..Default::default()
        }
        .run(
            None,
            move |seen| {
                let odd = seen.failures.iter().find(|error| {
                    !matches!(error, Error::Frame(cause)
                        if matches!(cause.close_code(), 1002 | 1007 | 1009))
                });
                assert!(odd.is_none(), "handler failure: {odd:?}");
                assert!(seen.allocated.is_none(), "reply allocation");
                assert_eq!(seen.calls, expected);
            },
            client,
        );
    }
}
