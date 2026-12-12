use o3::buffer::write::{Append, Init as _};

use crate::{
    inbound::{self, ClientPeer},
    mask::Key,
    server::{
        Error, Phase,
        app::{Sink, frames::Frames},
        output::Output,
    },
};

mod sealed;

pub(super) enum Mask {
    Commit(Phase),
    Restore,
}

pub(super) struct Selection<'state, S> {
    source: S,
    frame: inbound::Admission<'state, ClientPeer>,
}

pub(super) trait Frame: AsRef<[u8]> + Sized {
    type Scratch;
    type Tail;
    const EMPTY: Self::Tail;

    fn tail(&self) -> Self::Tail;

    fn read<H: Sink>(
        self,
        input: &mut inbound::Inbound<ClientPeer>,
        limit: usize,
        scratch: &mut Self::Scratch,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<Option<(Mask, Self)>, Error> {
        let frame = match input.decode(self.as_ref(), limit).map_err(Error::Frame)? {
            inbound::Decode::NeedMore => return Ok(None),
            inbound::Decode::Ready(frame) => frame,
        };
        Self::unmask(
            Selection {
                source: self,
                frame,
            },
            scratch,
            frames,
            out,
        )
        .map(Some)
    }

    fn unmask<H: Sink>(
        selected: Selection<'_, Self>,
        scratch: &mut Self::Scratch,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<(Mask, Self), Error>;
}

impl Frame for &mut [u8] {
    type Scratch = ();
    type Tail = usize;
    const EMPTY: usize = 0;

    fn tail(&self) -> usize {
        self.len()
    }

    fn unmask<H: Sink>(
        selected: Selection<'_, Self>,
        _: &mut (),
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<(Mask, Self), Error> {
        let (frame, body, tail) = sealed::retained(selected);
        let mask = Key::new(frame.mask());
        let result = frame
            .prepare(mask.apply(body))
            .map(|ready| frames.consume(ready, out));
        if !matches!(result, Ok(Mask::Commit(_))) {
            mask.apply(body);
        }
        Ok((result.map_err(Error::Frame)?, tail))
    }
}

impl Frame for &[u8] {
    type Scratch = Vec<u8>;
    type Tail = Self;
    const EMPTY: Self = &[];

    fn tail(&self) -> Self {
        self
    }

    fn unmask<H: Sink>(
        selected: Selection<'_, Self>,
        scratch: &mut Vec<u8>,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<(Mask, Self), Error> {
        let (frame, body, tail) = sealed::borrowed(selected);
        scratch.clear();
        Append::new(scratch)
            .try_init(&Key::new(frame.mask()).initializer(body))
            .map_err(Error::Reserve)?;
        let ready = frame.prepare(scratch).map_err(Error::Frame)?;
        Ok((frames.consume(ready, out), tail))
    }
}
