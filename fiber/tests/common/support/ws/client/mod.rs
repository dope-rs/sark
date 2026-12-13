use crate::common::Probe as _;
use dope_fiber::session::Drive as _;
pub mod topology;
use std::{
    cell, net,
    pin::{Pin, pin},
    task::Poll,
};

use dope::core::{
    driver::{Local, schedule::ready::wake::Address},
    executor::drive,
};
use dope_fiber::task::PollFn;

use dope_test::{reclaim::Events, turn};
use sark_core::manifold::client::Operation;
use sark_fiber::exec::Task;
use sark_ws::{
    client,
    client::{headers, mode},
};

#[derive(Debug)]
pub enum Failure {
    Topology(topology::Error),
    Runtime(drive::Error),
    Guard(turn::Run),
    Client(client::Error),
    Active(client::Active),
}

pub struct Waiters<'app, 'd, B>(pub client::Handle<'app, 'app, 'd, B>);

impl<'d, B> Operation<'d> for Waiters<'_, 'd, B> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, driver: &mut Local<'d>, wake: Address<'d>) -> Poll<()> {
        let handle = self.0;
        {
            let mut first = pin!(handle.wait_active());
            for _ in 0..2 {
                assert!(first.as_mut().poll(driver, wake).is_pending());
            }
            assert!(matches!(
                pin!(handle.wait_active()).poll(driver, wake),
                Poll::Ready(Err(client::Active::QueueFull { capacity: 1, wake: returned }))
                    if returned == wake
            ));
        }
        assert!(pin!(handle.wait_active()).poll(driver, wake).is_pending());
        Poll::Ready(())
    }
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

    pub fn run(self, goal: Goal<'_>, reports: &mut Events) -> Result<Observation, Failure> {
        let state = cell::Cell::new(Observation::default());
        let hook = Capture {
            state: &state,
            added_headers: self.added_headers,
            remove_headers: self.remove_headers,
        };
        let result = topology::Plan::new(self.address, self.config, 1, 16)
            .enter::<_, mode::Observe, _>(
                hook,
                |app| {
                    let closing = matches!(goal, Goal::Close);
                    if !closing {
                        let handle = app.root_client();
                        turn::TEST
                            .try_run(app, Task(handle.wait_active()))
                            .map_err(Failure::Guard)?
                            .map_err(|cause| Failure::Active(cause.cause()))?;
                    }
                    match goal {
                        Goal::Open => return Ok(state.take()),
                        Goal::Echo(data) => {
                            let handle = app.root_client();
                            app.drive((), Task(handle.send_text(data)))
                                .map_err(Failure::Runtime)?
                                .map_err(Failure::Client)?;
                        }
                        Goal::Message | Goal::Close => {}
                    }
                    turn::TEST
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
                reports,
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
        req.finish_with(&self.added_headers, &self.remove_headers)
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
