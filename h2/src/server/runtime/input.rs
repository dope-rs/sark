use crate::{
    conn,
    server::{Connection, Incoming, app},
};
use dope::core::driver::route::Identity;
use dope::manifold::app::receive;
use dope::manifold::network::wire::{self, receive::scoped};
use o3::buffer::{resident, write::consume::scope};
use std::{ops::ControlFlow, task::Poll};

type Parts<'a, 's, 'w, 'd, F, E, W, P> = (
    &'a mut Connection<'d, F, E>,
    Option<&'a mut Source<'s, 'w, 'd, W, P>>,
);

pub struct Ingress<'a, 's, 'w, 'd: 'w, ID: Identity + 'd, A: app::Spec<'d, ID>, W: wire::Spec + 'w>(
    Parts<'a, 's, 'w, 'd, A::Fields, A::Evidence, W, ID::Path>,
);

impl<'a, 's, 'w, 'd, ID: Identity + 'd, A: app::Spec<'d, ID>, W: wire::Spec + 'w>
    Ingress<'a, 's, 'w, 'd, ID, A, W>
{
    pub(in crate::server::runtime) fn new(
        parts: Parts<'a, 's, 'w, 'd, A::Fields, A::Evidence, W, ID::Path>,
    ) -> Self {
        Self(parts)
    }

    pub fn native(&mut self) -> &mut Connection<'d, A::Fields, A::Evidence> {
        self.0.0
    }

    pub fn next_event(
        &mut self,
        parsed: &mut Result<Poll<()>, conn::Error>,
    ) -> Option<Incoming<'_, 'd, A::Fields, A::Evidence>> {
        let (conn, source) = &mut self.0;
        let mut native = &mut **conn;
        *parsed = loop {
            native = match Incoming::new(native) {
                Ok(ready) => return Some(ready),
                Err(empty) => empty,
            };
            let result = match source.as_deref_mut() {
                Some(src) => match &src.head {
                    Ok(Some(head)) => {
                        let result =
                            native
                                .ingress()
                                .read(head.input(), head.budget(), &mut src.consumed);
                        if result.is_err() && !native.is_blocked() {
                            src.discard();
                            break result;
                        }
                        match src.advance() {
                            ControlFlow::Break(()) => break Ok(Poll::Pending),
                            ControlFlow::Continue(Poll::Ready(()))
                                if matches!(result, Ok(Poll::Pending)) =>
                            {
                                continue;
                            }
                            _ => {}
                        }
                        result
                    }
                    Ok(None) => native.ingress().resume(),
                    Err(_) => break Ok(Poll::Pending),
                },
                None => native.ingress().resume(),
            };
            if !matches!(result, Ok(Poll::Ready(()))) {
                break result;
            }
        };
        None
    }
}

pub(super) struct Source<'s, 'w, 'd: 'w, W: wire::Spec + 'w, P: resident::Payer> {
    head: Result<Option<scoped::Head<'s, 'w, 'd, W, P>>, scope::Error>,
    consumed: usize,
}

impl<'s, 'w, 'd, W: wire::Spec + 'w, P: resident::Payer> Source<'s, 'w, 'd, W, P> {
    pub(super) fn new(head: Option<scoped::Head<'s, 'w, 'd, W, P>>, consumed: usize) -> Self {
        Self {
            head: Ok(head),
            consumed,
        }
    }

    pub(super) fn advance(&mut self) -> ControlFlow<(), Poll<()>> {
        if let Ok(slot) = &mut self.head
            && let Some(current) = slot
            && self.consumed == current.input().as_ref().len()
            && let Some(head) = slot.take()
        {
            self.head = head.finish();
            self.consumed = 0;
            return match self.head {
                Err(_) => ControlFlow::Break(()),
                Ok(Some(_)) => ControlFlow::Continue(Poll::Ready(())),
                Ok(None) => ControlFlow::Continue(Poll::Pending),
            };
        }
        ControlFlow::Continue(Poll::Pending)
    }

    pub(super) fn discard(&mut self) {
        if let Ok(head) = &mut self.head {
            *head = None;
        }
    }

    pub(super) fn is_failed(&self) -> bool {
        self.head.is_err()
    }

    pub(super) fn settle(self) -> Result<receive::Outcome, scoped::Pending<'s>> {
        let rest = match self.head {
            Ok(Some(head)) if self.consumed != 0 => head.consume_max(self.consumed),
            other => other,
        };
        match rest {
            Ok(Some(head)) => Err(head.defer()),
            Ok(None) => Ok(receive::Outcome::Continue),
            Err(error) => Ok(receive::Outcome::Failed(receive::Failure::Input(error))),
        }
    }
}
