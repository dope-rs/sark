use core::marker;

use o3::buffer::{self, pool, storage, write::consume};

use crate::{Reason, Status};

pub(crate) mod raw;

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
        let mut owner = match storage::Owned::try_with(message.encoded_len()) {
            Ok(owner) => owner,
            Err(storage::AllocError::Capacity(error)) => {
                return Err(Status::capacity(Reason::MessageLarge, error));
            }
            Err(error) => return Err(error.into()),
        };
        raw::replace(&mut owner, message);
        *self = owner.freeze();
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
        let len = message.encoded_len();
        if let Err(error) = consume::Error::check(len, self.capacity().get() as usize) {
            let (required, _) = error.into_parts();
            return Err(if len > u32::MAX as usize {
                Status::capacity(
                    Reason::MessageLarge,
                    consume::Error::new(required, u32::MAX as usize),
                )
            } else {
                Status::capacity(Reason::RetainedCapacity, error)
            });
        }
        raw::replace(&mut self, message);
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
