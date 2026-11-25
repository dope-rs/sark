use std::mem;

use o3::buffer::write::{Init as _, Sink as _, SpareExt as _, Staged};

use crate::{
    inbound::{self, ClientPeer},
    server::{Acc, Error, Phase, app::{Sink, frames::Frames}, output::Output},
};

pub(super) enum Mask {
    Commit(Phase),
    Restore(Phase),
}

pub(super) trait Frame {
    fn bytes(&self) -> &[u8];

    fn read<'state, H: Sink>(
        &mut self,
        input: &'state mut inbound::Inbound<ClientPeer>,
        limit: usize,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<Option<Mask>, Error>
    where
        Self: Sized,
    {
        let frame = match input.decode(self.bytes(), limit).map_err(Error::Frame)? {
            inbound::Decode::NeedMore => return Ok(None),
            inbound::Decode::Ready(frame) => frame,
        };
        Self::unmask(
            Selection {
                source: self,
                frame,
            },
            frames,
            out,
        )
        .map(Some)
    }

    fn unmask<'state, H: Sink>(
        selected: Selection<'_, 'state, Self>,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<Mask, Error>
    where
        Self: Sized;

    fn finish(self, discard: bool) -> Result<(), Error>;
}

pub(super) struct Selection<'source, 'state, S> {
    source: &'source mut S,
    frame: inbound::Admission<'state, ClientPeer>,
}

pub(super) struct Borrowed<'a> {
    pub(super) chunk: &'a [u8],
    pub(super) scratch: &'a mut Vec<u8>,
    pub(super) acc: &'a mut Acc,
}

impl Frame for &mut &mut [u8] {
    fn bytes(&self) -> &[u8] {
        self
    }

    fn unmask<'state, H: Sink>(
        selected: Selection<'_, 'state, Self>,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<Mask, Error> {
        let Selection { source, frame } = selected;
        let end = frame.frame_len().get();
        let mask = crate::mask::Key::new(frame.mask());
        // SAFETY: Selection exclusively retains the same source whose complete
        // frame was admitted; decoding and projection cannot change its extent.
        let payload = unsafe { source.get_unchecked_mut(frame.range()) };
        let result = match frame.prepare(mask.apply(payload)) {
            Ok(prepared) => Ok(frames.consume(prepared, out)),
            Err(error) => Err(Error::Frame(error)),
        };
        match &result {
            Err(_) | Ok(Mask::Restore(_)) => {
                mask.apply(payload);
            }
            Ok(Mask::Commit(_)) => {
                // SAFETY: this exact frame's admitted end remains within the
                // original source; only its disjoint payload bytes were changed.
                **source = unsafe { mem::take(*source).get_unchecked_mut(end..) };
            }
        }
        result
    }

    fn finish(self, discard: bool) -> Result<(), Error> {
        if discard {
            *self = &mut [];
        }
        Ok(())
    }
}

impl Frame for Borrowed<'_> {
    fn bytes(&self) -> &[u8] {
        self.chunk
    }

    fn unmask<'state, H: Sink>(
        selected: Selection<'_, 'state, Self>,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<Mask, Error> {
        let Selection { source, frame } = selected;
        let end = frame.frame_len().get();
        // SAFETY: Selection binds this exact unchanged chunk to its admitted
        // complete frame; the exclusive source borrow prevents replacement.
        let payload = unsafe { source.chunk.get_unchecked(frame.range()) };
        source.scratch.clear();
        let mut stage =
            Staged::try_reserve(source.scratch, payload.len() as u32).map_err(Error::Reserve)?;
        {
            let mut spare = stage.spare();
            let mut writer = spare.bounded();
            writer.try_init(&crate::mask::Key::new(frame.mask()).initializer(payload))?;
            writer.commit();
            spare.commit();
        }
        stage.commit();
        let result = frames.consume(frame.prepare(source.scratch).map_err(Error::Frame)?, out);
        if matches!(&result, Mask::Commit(_)) {
            // SAFETY: the same source retained above is still unchanged, and
            // the admitted frame proves this suffix starts within its extent.
            source.chunk = unsafe { source.chunk.get_unchecked(end..) };
        }
        Ok(result)
    }

    fn finish(self, discard: bool) -> Result<(), Error> {
        self.acc.clear();
        if !discard {
            self.acc.write_slice(self.chunk).map_err(Error::Allocate)?;
        }
        Ok(())
    }
}
