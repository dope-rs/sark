use crate::wire::frame;
use o3::data::bytes::write;
use sark::reply;

/// a value behind its frame
pub(crate) struct Message<T> {
    value: T,
    size: u32,
}

impl<T: prost::Message> Message<T> {
    pub(crate) fn new(value: T) -> Result<Self, crate::Status> {
        let size = u32::try_from(value.encoded_len());
        let size = size.map_err(|_large| crate::Status::resource_exhausted("reply too large"))?;
        Ok(Self { value, size })
    }

    fn whole(self) -> Vec<u8> {
        let head = frame::Frame::head(self.size);
        let mut bytes = Vec::with_capacity(head.len() + self.size as usize);
        bytes.extend(head);
        self.value.encode_raw(&mut bytes);
        bytes
    }

    pub(crate) fn lay<C: reply::Carrier, H: reply::Headers>(
        self,
        out: reply::Out<'_, C, H>,
        trailers: impl reply::Headers,
    ) -> reply::Sent {
        let out = out.trailers(trailers);
        if self.size as usize > frame::Frame::NEAR {
            out.load(&crate::MEDIA, self.whole().into())
        } else {
            out.write(self)
        }
    }
}

impl<T: prost::Message> reply::Body for Message<T> {
    const MEDIA: &'static reply::Media = &crate::MEDIA;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> sark::Result<()> {
        out.run((head, frame::Frame::head(self.size)));
        match out.room(self.size as usize) {
            Some(mut room) => self.value.encode_raw(&mut room),
            None => out.run(self.value.encode_to_vec().as_slice()),
        }
        Ok(())
    }
}

impl<T: prost::Message> sark::Response for Message<T> {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        self.lay(out, ())
    }
}
