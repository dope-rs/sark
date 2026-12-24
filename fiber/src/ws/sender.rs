use crate::ws;

/// what is said to the peer, from any place of the handler
#[derive(Clone, Copy)]
pub struct Sender<'s>(&'s sark::Link);

impl<'s> Sender<'s> {
    pub(super) const fn new(link: &'s sark::Link) -> Self {
        Self(link)
    }

    #[inline(always)]
    pub fn send<M, T: ws::Say<M>>(&self, value: T) -> ws::Flush<'s> {
        let link = self.0;
        match link.way() {
            sark::Way::Open => {
                use dope_fiber::Turn;
                let sent = Turn::space(|space| ws::Flush::new(link, value.say(Some(space))));
                sent.unwrap_or_else(|| ws::Flush::fail(sark::Status::CONFLICT))
            }
            sark::Way::Busy => ws::Flush::new(link, value.say(None)),
            sark::Way::Shut => ws::Flush::fail(sark::Status::GONE),
        }
    }

    pub fn close(&self, code: u16, reason: &str) -> ws::Flush<'s> {
        let Some(code) = sark_ws::Close::new(code) else {
            return ws::Flush::fail(sark::Status::BAD_REQUEST);
        };
        if reason.len() > sark_ws::Close::REASON {
            return ws::Flush::fail(sark::Status::CONTENT_TOO_LARGE);
        }
        if self.0.way() == sark::Way::Shut {
            return ws::Flush::fail(sark::Status::GONE);
        }
        self.end(code, reason);
        ws::Flush::DONE
    }

    pub(super) fn end(&self, code: sark_ws::Close, reason: &str) {
        let head = code.frame(reason.len());
        self.0.hold([&head, reason.as_bytes()].concat().into());
        self.0.shut();
    }
}
