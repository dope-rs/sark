use core::marker;

use o3::buffer::{self, pool, storage, write::SpareExt as _};

use crate::{Reason, Status};

pub mod raw;

pub trait Sink: Sized {
    type Output;

    fn try_write<const N: usize>(
        self,
        source: Option<buffer::raw::Slices<'_, N>>,
    ) -> Result<Self::Output, Status>;

    fn try_prost<M: prost::Message>(self, message: &M) -> Result<Self::Output, Status>;

    fn try_slices<const N: usize>(self, sources: [&[u8]; N]) -> Result<Self::Output, Status> {
        let source = buffer::raw::Slices::try_new(sources)
            .map_err(|error| Status::capacity(Reason::MessageLarge, error))?;
        self.try_write(source)
    }
}

pub(crate) fn length(len: usize) -> Result<u32, buffer::write::consume::Error> {
    buffer::write::consume::Error::check(len, u32::MAX as usize)?;
    Ok(len as u32)
}

pub(crate) fn owned<M: prost::Message>(message: &M, len: u32) -> Result<storage::Shared, Status> {
    let mut owner = storage::Owned::try_with(len as usize)?;
    let mut spare = owner.spare();
    // SAFETY: advance this disjoint staged count only by the initialized suffix below.
    let (count, output) = unsafe { spare.spare_parts() };
    // SAFETY: this same stage retains the admitted suffix; only written bytes are published.
    let written = unsafe { raw::encode(message, output) };
    *count = buffer::raw::Length::from_usize(written);
    o3::buffer::write::Commit::commit(spare);
    Ok(owner.freeze())
}

impl Sink for &mut storage::Shared {
    type Output = ();

    fn try_write<const N: usize>(
        self,
        source: Option<buffer::raw::Slices<'_, N>>,
    ) -> Result<(), Status> {
        *self = match source {
            Some(source) => source
                .try_owned()
                .map_err(storage::AllocError::Exhausted)?
                .into_shared(),
            None => storage::Shared::new(),
        };
        Ok(())
    }

    fn try_prost<M: prost::Message>(self, message: &M) -> Result<(), Status> {
        let len = match length(message.encoded_len()) {
            Ok(len) => len,
            Err(error) => return Err(Status::capacity(Reason::MessageLarge, error)),
        };
        *self = owned(message, len)?;
        Ok(())
    }
}

impl Sink for pool::Span {
    type Output = storage::Shared;

    fn try_write<const N: usize>(
        mut self,
        source: Option<buffer::raw::Slices<'_, N>>,
    ) -> Result<Self::Output, Status> {
        self.truncate(0);
        let frozen = match source {
            Some(source) => self
                .try_copy(source)
                .map_err(|error| Status::capacity(Reason::RetainedCapacity, error))?,
            None => self.freeze(),
        };
        Ok(frozen.into_shared())
    }

    fn try_prost<M: prost::Message>(mut self, message: &M) -> Result<Self::Output, Status> {
        let len = match length(message.encoded_len()) {
            Ok(len) => len,
            Err(error) => return Err(Status::capacity(Reason::MessageLarge, error)),
        };
        buffer::write::consume::Error::check(len as usize, self.capacity().get() as usize)
            .map_err(|error| Status::capacity(Reason::RetainedCapacity, error))?;
        self.truncate(0);
        let mut spare = self.spare();
        // SAFETY: the empty stage publishes only the initialized suffix below.
        let (count, output) = unsafe { spare.spare_parts() };
        // SAFETY: this stage retains its admitted pool slot and exclusive suffix.
        let written = unsafe { raw::encode(message, output) };
        *count = buffer::raw::Length::from_usize(written);
        o3::buffer::write::Commit::commit(spare);
        Ok(self.freeze().into_shared())
    }
}

#[derive(Default)]
pub struct Prost<Encode, Decode = Encode>(marker::PhantomData<fn() -> (Encode, Decode)>);

impl<Encode, Decode> Prost<Encode, Decode> {
    pub const fn new() -> Self {
        Self(marker::PhantomData)
    }
}

impl<Encode, Decode> crate::Codec for Prost<Encode, Decode>
where
    Encode: prost::Message,
    Decode: prost::Message + Default,
{
    type Encode = Encode;
    type Decode<'a, 'd>
        = Decode
    where
        'd: 'a;
    type Owned<'d> = Decode;

    fn encode<S: Sink>(&mut self, item: &Encode, sink: S) -> Result<S::Output, crate::Status> {
        sink.try_prost(item)
    }

    fn decode<'a, 'd: 'a>(
        &mut self,
        input: &'a crate::message::Frame<'d>,
    ) -> Result<Decode, crate::Status> {
        Ok(Decode::decode(input.cursor())?)
    }

    fn decode_frame<'d>(
        &mut self,
        frame: crate::message::Frame<'d>,
    ) -> Result<Decode, crate::Status> {
        self.decode(&frame)
    }
}
