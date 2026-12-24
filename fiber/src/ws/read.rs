use crate::ws;
use dope_fiber::ask::part;
use std::{pin, task};

pub struct Read<'a, 's>(pub(super) Option<&'a mut ws::Receiver<'s>>);

impl<'a, 's> part::Try for Read<'a, 's> {
    const EAGER: bool = true;

    type Kind = part::Lends;
    type Part = Option<(&'a mut ws::Receiver<'s>, ws::Place)>;
    type Good<'l> = Option<ws::Message<'l>>;
    type Owned = Self::Good<'static>;
    type Bad = sark::Error;

    #[inline(always)]
    fn look<'l>(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> task::Poll<sark::Result<Self::Good<'l>>> {
        use sark::Way;
        let Some(receiver) = self.0.as_mut() else {
            return task::Poll::Ready(Ok(None));
        };
        if receiver.link.way() == Way::Open {
            use sark_ws::inbox::Near;
            match receiver.inbox.near(&turn.io.input) {
                Near::Front(front) if let Some(bytes) = turn.io.lend(front.count(), loan) => {
                    return task::Poll::Ready(receiver.read(front, bytes, turn.seen));
                }
                Near::Dry if !turn.io.ended => {
                    turn.io.read();
                    return task::Poll::Pending;
                }
                _ => {}
            }
        }
        task::Poll::Ready(match task::ready!(receiver.next(turn))? {
            Some(place) => receiver.give(place, turn, loan),
            None => Ok(None),
        })
    }

    #[inline(always)]
    fn first<'l>(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> Option<task::Poll<sark::Result<Self::Good<'l>>>> {
        Some(pin::Pin::new(self).look(turn, loan))
    }

    fn step(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<sark::Result<Self::Part>> {
        let Some(receiver) = self.0.as_mut() else {
            return task::Poll::Ready(Ok(None));
        };
        let place = task::ready!(receiver.next(turn))?;
        let part = place.and_then(|place| Some((self.0.take()?, place)));
        task::Poll::Ready(Ok(part))
    }

    fn lend<'l>(
        part: Self::Part,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> sark::Result<Self::Good<'l>> {
        match part {
            Some((receiver, place)) => receiver.give(place, turn, loan),
            None => Ok(None),
        }
    }

    fn to_owned(good: Self::Good<'_>) -> sark::Result<Self::Owned> {
        Ok(good.map(ws::Message::into_owned))
    }
}
