use std::ops::ControlFlow;

use o3::{buffer::{resident, segments}, depot::queue::group};

use crate::{
    conn::{
        outputs,
        outputs::{modes, payloads, wire},
    },
    stream,
};

/// The admitted header block and its actual queue destination.
pub(super) struct Owned<'a, 'd> {
    slot: payloads::Entry<'a, 'd>,
    mark: payloads::Mark,
    stream: stream::Key,
    block: wire::Block,
}

impl<'a, 'd> Owned<'a, 'd> {
    pub(super) fn try_new(
        outbound: &'a mut outputs::Outbound<'d>,
        stream: stream::Key,
        block: wire::Block,
    ) -> Result<ControlFlow<(wire::Block, outputs::Full), Self>, (group::Error<1>, wire::Block)>
    {
        let len = block.as_ref().len();
        if !outbound
            .room::<modes::Retained>()
            .is_some_and(|room| len <= room)
        {
            return Ok(ControlFlow::Break((
                block,
                outbound.full::<modes::Retained>(len),
            )));
        }
        let mark = outbound.head.after(outbound.bytes.len());
        let slot = match outbound.payloads.try_reserve(u64::MAX) {
            Ok(slot) => slot,
            Err(error) => return Err((error, block)),
        };
        Ok(ControlFlow::Continue(Self {
            slot,
            mark,
            stream,
            block,
        }))
    }

    pub(super) fn commit(self) {
        let body = segments::Source::from(resident::Shared::from(self.block.into_shared()));
        let payload = payloads::Shared::wire(self.stream, self.mark, body);
        self.slot.insert(payload);
    }
}
