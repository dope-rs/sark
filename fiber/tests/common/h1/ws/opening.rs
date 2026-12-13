use std::{cell::Cell, net::SocketAddr, ops::ControlFlow};

use dope_test::harness::{observe::VecCellExt as _, server::Pair};
use sark_ws::server::{self, app::Sink};

use crate::common::h1::ws::{FRAME, Failure, Plan, Probe, State};

#[derive(Clone, Copy)]
pub struct Authorized<'a> {
    allowed: Option<(&'a [u8], &'a [u8])>,
    openings: &'a Cell<usize>,
    messages: &'a Cell<usize>,
    failures: &'a Cell<Vec<server::Error>>,
}

impl Sink for Authorized<'_> {
    type Capacity = usize;

    fn opening(&self, request: server::Opening<'_>) -> Result<(), server::Error> {
        self.openings.set(self.openings.get() + 1);
        assert_eq!(request.authority, "x");
        assert_eq!(request.target, "/");
        match self.allowed {
            Some((origin, cookie))
                if request.origin == Some(origin) && request.cookie == Some(cookie) =>
            {
                Ok(())
            }
            None if request.origin.is_none() => Ok(()),
            _ => Err(server::Error::Forbidden),
        }
    }

    fn message(
        &self,
        _: server::Message<'_>,
        _: server::Response<'_>,
    ) -> Result<ControlFlow<()>, server::Error> {
        self.messages.set(self.messages.get() + 1);
        Ok(ControlFlow::Break(()))
    }

    fn failed(&self, error: server::Error) {
        self.failures.push(error);
    }
}

impl Authorized<'_> {
    pub fn try_serve(
        allowed: Option<(&[u8], &[u8])>,
        client: impl FnOnce(SocketAddr) -> Result<(), Failure>,
    ) -> Result<(usize, usize, Vec<server::Error>, Probe), Failure> {
        let mut openings = 0;
        let mut messages = 0;
        let mut failures = Vec::new();
        let mut probe = Probe::default();
        Pair::bind()
            .map_err(Failure::Bind)?
            .check(
                |context, bound| {
                    let state = State {
                        sink: Authorized {
                            allowed,
                            openings: Cell::from_mut(&mut openings),
                            messages: Cell::from_mut(&mut messages),
                            failures: Cell::from_mut(&mut failures),
                        },
                        message: FRAME,
                    };
                    Plan::default().try_serve(context, bound, &state, &mut probe)
                },
                client,
                |result| std::assert_matches!(result, Ok(())),
            )
            .map_err(Failure::Run)??;
        Ok((openings, messages, failures, probe))
    }
}
