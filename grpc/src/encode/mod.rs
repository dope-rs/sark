use core::marker;

use o3::buffer::{pool, storage, write::consume};

use crate::{Codec, Reason, Status, message::Frame};

pub mod raw;

#[repr(transparent)]
pub struct Protobuf<T>(pub(crate) T);

impl<P: Iterator> Iterator for Protobuf<P> {
    type Item = Protobuf<P::Item>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(Protobuf)
    }
}

pub struct Bytes;

impl Codec for Bytes {
    type Encode = [u8];
    type Decode<'d> = Frame<'d>;

    fn encode(&mut self, bytes: &[u8], mut target: pool::Span) -> Result<storage::Shared, Status> {
        target.truncate(0);
        if !bytes.is_empty() {
            target.try_append(bytes).map_err(capacity)?.commit();
        }
        Ok(target.freeze().into_shared())
    }

    fn decode<'d>(&mut self, frame: Frame<'d>) -> Result<Frame<'d>, Status> {
        Ok(frame)
    }
}

fn capacity(error: consume::Error) -> Status {
    let (required, _) = error.into_parts();
    if required.get() > u32::MAX as usize {
        Status::capacity(
            Reason::MessageLarge,
            consume::Error::new(required, u32::MAX as usize),
        )
    } else {
        Status::capacity(Reason::RetainedCapacity, error)
    }
}

#[derive(Default)]
pub struct Prost<Encode, Decode = Encode>(marker::PhantomData<fn() -> (Encode, Decode)>);

impl<Encode, Decode> Prost<Encode, Decode> {
    pub const fn new() -> Self {
        Self(marker::PhantomData)
    }
}

impl<Encode: prost::Message> Prost<Encode> {
    pub fn try_shared(message: &Encode) -> Result<storage::Shared, Status> {
        let mut owner = match storage::Owned::try_with(message.encoded_len()) {
            Ok(owner) => owner,
            Err(storage::AllocError::Capacity(error)) => {
                return Err(Status::capacity(Reason::MessageLarge, error));
            }
            Err(error) => return Err(error.into()),
        };
        raw::replace(&mut owner, message);
        Ok(owner.freeze())
    }
}

impl<Encode, Decode> Codec for Prost<Encode, Decode>
where
    Encode: prost::Message,
    Decode: prost::Message + Default,
{
    type Encode = Encode;
    type Decode<'d> = Decode;

    fn encode(&mut self, item: &Encode, mut target: pool::Span) -> Result<storage::Shared, Status> {
        consume::Error::check(item.encoded_len(), target.capacity().get() as usize)
            .map_err(capacity)?;
        raw::replace(&mut target, item);
        Ok(target.freeze().into_shared())
    }

    fn decode(&mut self, frame: Frame<'_>) -> Result<Decode, Status> {
        Ok(Decode::decode(frame.cursor())?)
    }
}
