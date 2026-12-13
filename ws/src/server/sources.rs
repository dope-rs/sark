use crate::{
    inbound::{self, ClientPeer},
    mask::Key,
    server::{
        Error, Phase,
        app::{Sink, frames::Frames},
        output::Output,
    },
};

pub(super) enum Mask {
    Commit(Phase),
    Restore,
}

pub(super) trait Frame: crate::frame::Wire {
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
        let Some((frame, body, tail)) = input.select(self, limit).map_err(Error::Frame)? else {
            return Ok(None);
        };
        let result = body.unmask(frame, scratch, frames, out)?;
        Ok(Some((result, tail)))
    }

    fn unmask<H: Sink>(
        self,
        frame: inbound::Admission<'_, ClientPeer>,
        scratch: &mut Self::Scratch,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<Mask, Error>;
}

impl Frame for &mut [u8] {
    type Scratch = ();
    type Tail = usize;
    const EMPTY: usize = 0;

    fn tail(&self) -> usize {
        self.len()
    }

    fn unmask<H: Sink>(
        self,
        frame: inbound::Admission<'_, ClientPeer>,
        _: &mut (),
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<Mask, Error> {
        let mask = Key::new(frame.mask());
        let result = frame
            .prepare(mask.apply(self))
            .map(|ready| frames.consume(ready, out));
        if !matches!(result, Ok(Mask::Commit(_))) {
            mask.apply(self);
        }
        result.map_err(Error::Frame)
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
        self,
        frame: inbound::Admission<'_, ClientPeer>,
        scratch: &mut Vec<u8>,
        frames: &Frames<'_, H>,
        out: &mut Output<'_>,
    ) -> Result<Mask, Error> {
        scratch.clear();
        Key::new(frame.mask())
            .try_copy(scratch, self)
            .map_err(Error::Reserve)?;
        let ready = frame.prepare(scratch).map_err(Error::Frame)?;
        Ok(frames.consume(ready, out))
    }
}
