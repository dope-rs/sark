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

type Parts<'a, 's, 'w, 'd, F, E, W, P> = (
    &'a mut Connection<'d, F, E>,
    Option<&'a mut Source<'s, 'w, 'd, W, P>>,
);

pub struct Ingress<
    'a,
    's,
    'w,
    'd: 'w,
    F: rules::Policy,
    E: event::Evidence,
    W: wire::Spec + 'w,
    P: resident::Payer,
>(Parts<'a, 's, 'w, 'd, F, E, W, P>);

impl<'a, 's, 'w, 'd, F: rules::Policy, E: event::Evidence, W: wire::Spec + 'w, P: resident::Payer>
    Ingress<'a, 's, 'w, 'd, F, E, W, P>
{
    pub(in crate::server::runtime) fn new(parts: Parts<'a, 's, 'w, 'd, F, E, W, P>) -> Self {
        Self(parts)
    }

    pub fn into_parts(self) -> Parts<'a, 's, 'w, 'd, F, E, W, P> {
        self.0
    }
}

pub struct Source<'s, 'w, 'd: 'w, W: wire::Spec + 'w, P: resident::Payer> {
    head: Result<Option<scoped::Head<'s, 'w, 'd, W, P>>, scope::Error>,
}

impl<'s, 'w, 'd, W: wire::Spec + 'w, P: resident::Payer> Source<'s, 'w, 'd, W, P> {
    pub(in crate::server) fn new(head: Option<scoped::Head<'s, 'w, 'd, W, P>>) -> Self {
        Self { head: Ok(head) }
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
        *parsed = 'events: loop {
            // SAFETY: only a returned event retains the exclusive connection loan.
            if let Some(ready) = unsafe { conn.as_mut() }.next_event() {
                return Some(ready);
            }
            let native = unsafe { conn.as_mut() };
            let loan = match source.as_deref_mut() {
                Some(src) => match &mut src.head {
                    Ok(slot) => slot.take().map(|head| (src, head)),
                    Err(_) => break Ok(Poll::Pending),
                },
                None => None,
            };
            let Some((src, mut head)) = loan else {
                match native.ingress().resume() {
                    Ok(Poll::Ready(())) => continue,
                    stopped => break stopped,
                }
            };
            loop {
                let mut consumed = 0;
                let result = unsafe {
                    native
                        .ingress()
                        .borrow_scope(head.input(), head.budget(), &mut consumed)
                };
                if result.is_err() && !native.is_blocked() {
                    break 'events result;
                }
                if consumed == 0 {
                    src.head = Ok(Some(head));
                } else {
                    match head.consume_max(consumed) {
                        Ok(Some(next)) if matches!(result, Ok(Poll::Pending)) => {
                            head = next;
                            continue;
                        }
                        Ok(next) => src.head = Ok(next),
                        Err(error) => {
                            src.head = Err(error);
                            break 'events Ok(Poll::Pending);
                        }
                    }
                }
                match result {
                    Ok(Poll::Ready(())) => continue 'events,
                    stopped => break 'events stopped,
                }
            }
        };
        None
    }
}
