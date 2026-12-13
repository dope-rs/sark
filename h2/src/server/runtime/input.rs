use crate::{
    conn,
    server::{Connection, Incoming, app},
};
use dope::core::driver::route::Identity;
use dope::manifold::app::receive;
use dope::manifold::network::wire::{self, receive::scoped};
use o3::buffer::{resident, write::consume::scope};
use std::task::Poll;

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
        *parsed = 'events: loop {
            native = match Incoming::new(native) {
                Ok(ready) => return Some(ready),
                Err(empty) => empty,
            };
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
                let result = native.ingress().borrow_head(&head, &mut consumed);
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

pub(super) struct Source<'s, 'w, 'd: 'w, W: wire::Spec + 'w, P: resident::Payer> {
    head: Result<Option<scoped::Head<'s, 'w, 'd, W, P>>, scope::Error>,
}

impl<'s, 'w, 'd, W: wire::Spec + 'w, P: resident::Payer> Source<'s, 'w, 'd, W, P> {
    pub(super) fn new(head: Option<scoped::Head<'s, 'w, 'd, W, P>>) -> Self {
        Self { head: Ok(head) }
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
        match self.head {
            Ok(Some(head)) => Err(head.defer()),
            Ok(None) => Ok(receive::Outcome::Continue),
            Err(error) => Ok(receive::Outcome::Failed(receive::Failure::Input(error))),
        }
    }
}
