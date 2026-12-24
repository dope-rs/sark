use crate::ws;
use dope_manifold::io;

/// what is said to the peer, from any place of the handler
#[derive(Clone, Copy)]
pub struct Sender<'s>(&'s sark::Link);

impl<'s> Sender<'s> {
    pub(super) const fn new(link: &'s sark::Link) -> Self {
        Self(link)
    }

    #[inline(always)]
    pub fn send<M, T: ws::Say<M>>(&self, value: T) -> ws::Flush<'s> {
        let (link, way) = (self.0, self.0.way());
        if way == sark::Way::Shut {
            return ws::Flush::fail(sark::Status::GONE);
        }
        let sent = dope_fiber::Turn::space(|space, seen| {
            let space = (way == sark::Way::Open).then_some(space);
            ws::Flush::new(link, value.say((space, seen)), seen)
        });
        sent.unwrap_or_else(|| ws::Flush::fail(sark::Status::CONFLICT))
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
        match dope_fiber::Turn::space(|_space, seen| self.end((code, reason), seen)) {
            Some(Ok(())) => ws::Flush::DONE,
            Some(Err(none)) => ws::Flush::fail(none.status()),
            None => ws::Flush::fail(sark::Status::CONFLICT),
        }
    }

    /// says why it ends, and nothing behind that; without a place for the words it ends all the same
    pub(super) fn end(
        &self,
        (code, reason): (sark_ws::Close, &str),
        seen: &io::Seen<'_, '_>,
    ) -> Result<(), sark::Refusal> {
        use sark::reply::Load;
        let head = code.frame(reason.len());
        let words = Load::from([&head, reason.as_bytes()].concat()).owe(seen);
        let told = words.and_then(|words| self.0.hold(words, seen));
        self.0.shut();
        told
    }
}
