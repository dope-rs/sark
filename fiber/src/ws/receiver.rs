use crate::ws;
use dope_fiber::ask;
use dope_manifold::io;
use sark_ws::{frame, inbox, role};
use std::task;

const ROOM: u32 = 16 << 10;

/// what the peer says
pub struct Receiver<'s> {
    pub(super) link: &'s sark::Link,
    pub(super) inbox: inbox::Inbox<role::Server>,
}

impl<'s> Receiver<'s> {
    pub(super) fn new(link: &'s sark::Link) -> Self {
        Self {
            link,
            inbox: inbox::Inbox::new((), link.most, ROOM, link.read),
        }
    }

    pub fn receive(&mut self) -> ask::Asked<ws::Read<'_, 's>> {
        ws::Read(Some(self)).into()
    }

    #[inline(never)]
    pub(super) fn next(
        &mut self,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<sark::Result<Option<ws::Place>>> {
        use sark::Way;
        match self.link.way() {
            Way::Open => {}
            Way::Busy => {
                turn.io.write();
                return task::Poll::Pending;
            }
            Way::Shut => return task::Poll::Ready(Ok(None)),
        }
        loop {
            use sark_ws::{
                frame::Kind,
                inbox::{Next, Stop},
            };
            let io = &mut turn.io;
            let place = match self.inbox.next(&mut io.input, &mut io.space, turn.seen) {
                Ok(Next::Front(front)) if front.kind == Kind::Pong => {
                    turn.io.input.take(front.count());
                    continue;
                }
                Ok(Next::Front(front)) => ws::Place::Front(front),
                Ok(Next::Whole) => ws::Place::Own,
                Ok(Next::More(_)) if turn.io.ended => {
                    self.link.shut();
                    return task::Poll::Ready(Err(sark::Status::GONE.into()));
                }
                Ok(Next::More(due)) => {
                    turn.io.read();
                    turn.by(due);
                    return task::Poll::Pending;
                }
                Err(Stop::Full) => {
                    turn.io.full();
                    return task::Poll::Pending;
                }
                Err(Stop::Over(_)) => {
                    self.link.shut();
                    return task::Poll::Ready(Ok(None));
                }
                Err(Stop::Fault(code)) => {
                    return task::Poll::Ready(Err(self.fault(code, turn.seen)));
                }
            };
            return task::Poll::Ready(Ok(Some(place)));
        }
    }

    #[inline(always)]
    pub(super) fn read<'l>(
        &self,
        front: frame::Front<role::Server>,
        bytes: &'l mut [u8],
        seen: &io::Seen<'_, '_>,
    ) -> sark::Result<Option<ws::Message<'l>>> {
        match front.read(bytes) {
            Ok(message) => Ok(Some(message)),
            Err(code) => Err(self.fault(code, seen)),
        }
    }

    pub(super) fn give<'l>(
        &mut self,
        place: ws::Place,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> sark::Result<Option<ws::Message<'l>>> {
        match place {
            ws::Place::Front(front) => match turn.io.lend(front.count(), loan) {
                Some(bytes) => self.read(front, bytes, turn.seen),
                None => Ok(None),
            },
            ws::Place::Own => Ok(self.inbox.take()),
        }
    }

    #[cold]
    fn fault(&self, code: sark_ws::Close, seen: &io::Seen<'_, '_>) -> sark::Error {
        use crate::ws::Sender;
        let told = Sender::new(self.link).end((code, ""), seen);
        match told {
            Ok(()) => sark::Status::BAD_REQUEST.cause(code),
            Err(none) => none.into(),
        }
    }
}
