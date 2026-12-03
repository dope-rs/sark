pub mod topology;
use dope::core::dope_sys::io::reactor::event;
use std::{cell, net, task::Poll};

use dope::core::driver::life::creation;
use dope::core::executor::task::{self, PollFn, wait};
use dope::core::executor::{drive, session};

use dope_test::fibers;
use o3::alloc;
use sark_ws::{
    client,
    client::{headers, mode},
};

#[derive(Debug)]
pub enum Failure {
    Topology(topology::Error),
    Runtime(drive::Error),
    Guard(fibers::Run),
    Client(client::Error),
    Active(client::Active<wait::Cause>),
}

/// Events captured from one installed WebSocket client.
#[derive(Default)]
pub struct Observation {
    opened: bool,
    reply: Option<String>,
    close: Option<client::Closed>,
}

impl Observation {
    /// Whether the client admitted the peer's upgrade response.
    #[must_use]
    pub const fn is_open(&self) -> bool {
        self.opened
    }

    /// Last text message observed by the client.
    #[must_use]
    pub fn reply(&self) -> Option<&str> {
        self.reply.as_deref()
    }

    /// Terminal reason observed by the client.
    #[must_use]
    pub fn close(&self) -> Option<&client::CloseReason> {
        self.close.as_ref().map(|closed| &closed.reason)
    }
}

/// Configures and runs an isolated Fiber WebSocket client probe.
pub struct Probe {
    address: net::SocketAddr,
    config: client::Config,
    added_headers: Vec<headers::Field>,
    remove_headers: Vec<String>,
}

impl Probe {
    /// Creates a probe for one already-listening peer.
    #[must_use]
    pub fn new(addr: net::SocketAddr, config: client::Config) -> Self {
        Self {
            address: addr,
            config,
            added_headers: Vec::new(),
            remove_headers: Vec::new(),
        }
    }

    /// Adds handler-owned fields to the opening handshake.
    pub fn with_headers(mut self, fields: Vec<(String, String)>) -> Result<Self, client::Error> {
        self.added_headers = fields
            .into_iter()
            .map(|(name, value)| headers::Field::new(name, value))
            .collect::<Result<_, _>>()?;
        Ok(self)
    }

    /// Removes configured fields from the opening handshake.
    #[must_use]
    pub fn omit(mut self, names: Vec<String>) -> Self {
        self.remove_headers = names;
        self
    }

    pub fn run<Report: event::Report<Event = crate::common::Reported>>(
        self,
        goal: Goal<'_>,
        policy: &mut Report,
        finish: impl for<'cause> FnOnce(
            Result<
                Result<
                    Result<
                        Result<Observation, Failure>,
                        session::Error<Result<Observation, Failure>>,
                    >,
                    topology::Error,
                >,
                creation::Cause<'cause, &'cause alloc::Error>,
            >,
        ) -> Result<Observation, Failure>,
    ) -> Result<Observation, Failure> {
        let state = cell::Cell::new(Observation::default());
        let hook = Capture {
            state: &state,
            added_headers: self.added_headers,
            remove_headers: self.remove_headers,
        };
        let result = topology::Plan::new(self.address, self.config, 1, 16)
            .enter::<_, mode::Observe, _, _>(
                hook,
                |app| {
                    let closing = matches!(goal, Goal::Close);
                    if !closing {
                        let handle = app.root_client();
                        fibers::TEST
                            .try_run(app, handle.wait_active())
                            .map_err(Failure::Guard)?
                            .map_err(|cause| Failure::Active(cause.cause()))?;
                    }
                    match goal {
                        Goal::Open => return Ok(state.take()),
                        Goal::Echo(data) => {
                            let handle = app.root_client();
                            app.drive(handle.send_text(data))
                                .map_err(Failure::Runtime)?
                                .map_err(Failure::Client)?;
                        }
                        Goal::Message | Goal::Close => {}
                    }
                    fibers::TEST
                        .try_run(
                            app,
                            PollFn::new(|cx| {
                                let observed = state.take();
                                let ready = if closing {
                                    observed.close.is_some()
                                } else {
                                    observed.reply.is_some()
                                };
                                state.set(observed);
                                if ready {
                                    return Poll::Ready(());
                                }
                                cx.wake();
                                Poll::Pending
                            }),
                        )
                        .map_err(Failure::Guard)?;
                    Ok(state.take())
                },
                policy,
                finish,
            );
        result.map_err(Failure::Topology)?
    }
}

pub enum Goal<'a> {
    Echo(&'a str),
    Open,
    Message,
    Close,
}

struct Capture<'a> {
    state: &'a cell::Cell<Observation>,
    added_headers: Vec<headers::Field>,
    remove_headers: Vec<String>,
}

impl client::Handshake for Capture<'_> {
    fn handshake(&mut self, req: headers::Request<'_>) -> Result<headers::Encoded, client::Error> {
        let edits = headers::Changes::new(&self.added_headers, &self.remove_headers);
        req.finish_edits(edits)
    }
}

impl client::Observer for Capture<'_> {
    fn open(&mut self) {
        let mut observed = self.state.take();
        observed.opened = true;
        self.state.set(observed);
    }

    fn message(&mut self, msg: client::Message<'_>) {
        if let client::Message::Text(text) = msg {
            let reply = text.to_owned();
            let mut observed = self.state.take();
            observed.reply = Some(reply);
            self.state.set(observed);
        }
    }

    fn close(&mut self, closed: client::Closed) {
        let mut observed = self.state.take();
        observed.close = Some(closed);
        self.state.set(observed);
    }
}
