use core::{mem, num::NonZero};

use o3::{
    buffer,
    buffer::{hold, resident, segments, storage, write::consume::Consume as _},
    mem::rc,
};
use sark_core::{life::session, manifold::stream::Boundary};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{
        self, event, machine,
        machine::streams,
        outputs::{modes, payloads},
    },
    stream,
};

#[repr(transparent)]
pub struct Retained<'a, 'd,
    R: crate::Role,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>> = storage::Shared,
    A: rules::Push = rules::RejectPush,
    E: event::Evidence = event::Retirement,
> {
    pub(super) conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
}

pub(super) struct Parts<'a> {
    pub(super) prefix: &'a [u8],
    pub(super) body: &'a mut storage::Shared,
    pub(super) off: usize,
    len: usize,
}

const _: () = {
    use core::mem::{align_of, size_of};

    assert!(size_of::<Retained<'static, 'static, crate::ClientRole>>() == size_of::<usize>());
    assert!(align_of::<Retained<'static, 'static, crate::ClientRole>>() == align_of::<usize>());
};

impl Parts<'_> {
    pub(super) fn try_take<'d>(
        self,
        amount: usize,
    ) -> Result<(payloads::Inline, segments::Source<'d>), rc::Error> {
        let head = amount.min(self.prefix.len());
        let used = amount - head;
        let inline = payloads::Inline::prefix(self.prefix, head);
        let body = if used == 0 {
            segments::Source::EMPTY
        } else {
            let mut body = if amount == self.len {
                mem::take(self.body)
            } else {
                self.body.try_clone()?
            };
            body.consume_max(self.off);
            let part = buffer::raw::Segment::prefix(body, used);
            segments::Source::from(resident::Shared::from(part))
        };
        Ok((inline, body))
    }
}

impl streams::Source for Parts<'_> {
    type Prefix<const N: usize> = Self;

    fn len<M: modes::Mode>(&self) -> usize {
        self.len
    }

    fn prefix<const N: usize>(self, _: usize) -> Result<Self, conn::Error> { Ok(self) }

    fn resident<const N: usize>(prefix: &Self, amount: usize) -> usize {
        let body = amount.saturating_sub(prefix.prefix.len());
        hold::Charge::from_owner(body, buffer::Residency::resident(&*prefix.body)).resident_bytes
    }
}

impl<'d, R, F, C, A, E> Retained<'_, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    A: rules::Push,
    E: event::Evidence,
{
    /// Queues a copied prefix and retained owner range without copying the body.
    pub fn try_parts(
        &mut self,
        key: stream::Key,
        prefix: &[u8],
        body: &mut storage::Shared,
        off: usize,
        boundary: Boundary,
    ) -> Result<conn::DataOutcome, conn::Error> {
        let tail = body.len().checked_sub(off).ok_or(conn::Error::DataRange {
            offset: off,
            prefix: prefix.len(),
            body: body.len(),
        })?;
        let parts = Parts {
            prefix,
            body,
            off,
            len: prefix.len() + tail,
        };
        let limit = if prefix.len() > payloads::INLINE_PREFIX {
            streams::Limit(NonZero::<usize>::MIN.saturating_add(payloads::INLINE_PREFIX - 1))
        } else {
            streams::Limit::QUANTUM
        };
        let ready = match streams::Prepared::<modes::Retained, _>::prepare::<0, _, _, _, _, _>(
            self.conn, key, parts, boundary, limit,
        ) {
            streams::Outcome::Ready(ready) => ready,
            streams::Outcome::Blocked(block) => {
                return Ok(conn::DataOutcome::Blocked(block));
            }
            streams::Outcome::Failed(error) => return Err(error),
        };
        let sent = ready.send()?;
        if matches!(sent.state, stream::State::Closed) {
            self.conn.state.active_streams.remove_key(key, false);
        }
        Ok(conn::DataOutcome::sent(sent.length.into_usize()))
    }
}

