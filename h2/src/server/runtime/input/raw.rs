use o3::buffer::storage::Shared;
use std::{ptr::NonNull, task::Poll};

use crate::block::Plan;
use crate::server::Connection;
use dope::manifold::app::receive;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::scoped;
use o3::buffer::{resident, write::consume::scope};
use sark_http::field::metadata::section::rules;

use crate::conn::{
    self, event,
    machine::{self, ready},
};

type Parts<'a, 's, 'w, 'd, F, E, W> = (
    &'a mut Connection<'d, F, E>,
    Option<&'a mut Source<'s, 'w, 'd, W>>,
);

pub struct Ingress<'a, 's, 'w, 'd: 'w, F: rules::Policy, E: event::Evidence, W: wire::Spec + 'w>(
    Parts<'a, 's, 'w, 'd, F, E, W>,
);

impl<'a, 's, 'w, 'd, F: rules::Policy, E: event::Evidence, W: wire::Spec + 'w>
    Ingress<'a, 's, 'w, 'd, F, E, W>
{
    pub(in crate::server::runtime) fn try_new(
        mut parts: Parts<'a, 's, 'w, 'd, F, E, W>,
    ) -> Result<Self, conn::Error> {
        if let Some(source) = parts.1.as_deref_mut()
            && let Err(error) = parts.0.ingress().try_bind(source.budget)
        {
            source.discard();
            return Err(error);
        }
        Ok(Self(parts))
    }

    pub fn into_parts(self) -> Parts<'a, 's, 'w, 'd, F, E, W> {
        self.0
    }
}

pub struct Source<'s, 'w, 'd: 'w, W: wire::Spec + 'w> {
    head: Result<Option<scoped::Head<'s, 'w, 'd, W>>, scope::Error>,
    budget: resident::Budget<'d>,
}

impl<'s, 'w, 'd, W: wire::Spec + 'w> Source<'s, 'w, 'd, W> {
    pub(in crate::server) fn new(input: scoped::Input<'s, 'w, 'd, W>) -> Self {
        Self {
            budget: *input.budget(),
            head: Ok(input.head()),
        }
    }

    pub(in crate::server) fn discard(&mut self) {
        if let Ok(head) = &mut self.head {
            *head = None;
        }
    }

    pub(in crate::server) fn is_failed(&self) -> bool {
        self.head.is_err()
    }

    pub(in crate::server) fn settle(self) -> Result<receive::Outcome, scoped::Pending<'s>> {
        match self.head {
            Ok(Some(head)) => Err(head.defer()),
            Ok(None) => Ok(receive::Outcome::Continue),
            Err(error) => Ok(receive::Outcome::Failed(receive::Failure::Input(error))),
        }
    }

    /// # Safety
    /// Source and native retain the same budget admitted by this input turn.
    pub unsafe fn next<'a, F: rules::Policy, E: event::Evidence>(
        mut source: Option<&mut Self>,
        conn: &'a mut machine::Connection<
            'd,
            Plan,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            E,
        >,
        parsed: &mut Result<Poll<()>, conn::Error>,
    ) -> Option<
        ready::raw::Incoming<'a, 'd, Plan, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
    > {
        let mut conn = NonNull::from(conn);
        loop {
            // SAFETY: only a returned event retains the exclusive connection loan.
            if let Some(ready) = unsafe { conn.as_mut() }.next_event() {
                return Some(ready);
            }
            let result = unsafe { Self::advance(source.as_deref_mut(), conn.as_mut()) };
            if !matches!(result, Ok(Poll::Ready(()))) {
                *parsed = result;
                return None;
            }
        }
    }

    unsafe fn advance<F: rules::Policy, E: event::Evidence>(
        source: Option<&mut Self>,
        conn: &mut machine::Connection<
            'd,
            Plan,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            E,
        >,
    ) -> Result<Poll<()>, conn::Error> {
        let Some(source) = source else {
            return conn.ingress().resume();
        };
        let Ok(current) = &mut source.head else {
            return Ok(Poll::Pending);
        };
        let Some(mut head) = current.take() else {
            return conn.ingress().resume();
        };
        loop {
            let mut consumed = 0;
            let result = unsafe {
                conn.ingress()
                    .borrow_scope(head.input(), head.budget(), &mut consumed)
            };
            if result.as_ref().is_err_and(|error| !error.is_pressure()) {
                return result;
            }
            if consumed == 0 {
                source.head = Ok(Some(head));
                return result;
            }
            let next = match head.consume_max(consumed) {
                Ok(input) => input.head(),
                Err(error) => {
                    source.head = Err(error);
                    return Ok(Poll::Pending);
                }
            };
            match (result, next) {
                (Ok(Poll::Pending), Some(next)) => head = next,
                (result, next) => {
                    source.head = Ok(next);
                    return result;
                }
            }
        }
    }
}
