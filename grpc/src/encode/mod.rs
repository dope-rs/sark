use core::marker;

use o3::buffer::{
    self, pool, storage,
    write::{self, Commit, Init as _, Sink as _, SpareExt as _, consume},
};

use crate::{
    Code, Codec, Reason, Status,
    message::{self, Frame},
};

mod sealed;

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
        sealed::replace(owner.spare(), message);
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
        target.truncate(0);
        sealed::replace(target.spare(), item);
        Ok(target.freeze().into_shared())
    }

    fn decode(&mut self, frame: Frame<'_>) -> Result<Decode, Status> {
        Ok(Decode::decode(frame.cursor())?)
    }
}

pub trait Payload {
    fn try_size(&self) -> Result<u32, Code>;
    fn write(&self, target: write::raw::Spare<'_>) -> Result<(), Code>;
}

impl<I> Payload for I
where
    for<'a> &'a I: buffer::raw::Initializer,
{
    fn try_size(&self) -> Result<u32, Code> {
        u32::try_from(buffer::raw::Initializer::len(&self))
            .map_err(|_error| Code::ResourceExhausted)
    }

    fn write(&self, mut target: write::raw::Spare<'_>) -> Result<(), Code> {
        target.try_init(self).map_err(|_error| Code::Internal)?;
        Commit::commit(target);
        Ok(())
    }
}

impl<M: prost::Message> Payload for Protobuf<M> {
    fn try_size(&self) -> Result<u32, Code> {
        u32::try_from(self.0.encoded_len()).map_err(|_error| Code::ResourceExhausted)
    }

    fn write(&self, target: write::raw::Spare<'_>) -> Result<(), Code> {
        sealed::replace(target, &self.0);
        Ok(())
    }
}

impl Payload for Frame<'_> {
    fn try_size(&self) -> Result<u32, Code> {
        Ok(self.len() as u32)
    }

    fn write(&self, mut target: write::raw::Spare<'_>) -> Result<(), Code> {
        for chunk in self.chunks() {
            target.write_slice(chunk).map_err(|_error| Code::Internal)?;
        }
        Commit::commit(target);
        Ok(())
    }
}

pub(crate) fn body(value: &impl Payload, mut out: write::raw::Spare<'_>) -> Result<(), Code> {
    value.write(out.spare())?;
    out.try_complete().map_err(|_error| Code::Internal)
}

pub(crate) fn frame(
    value: &impl Payload,
    mut out: write::raw::Spare<'_>,
    header: [u8; message::HEADER_LEN],
) -> Result<(), Code> {
    let mut frame = write::raw::Header::try_new(&mut out).map_err(|_error| Code::Internal)?;
    body(value, frame.spare())?;
    frame.commit(header);
    Commit::commit(out);
    Ok(())
}
