use crate::wire::frame;
use o3::data::bytes::write;
use sark::reply;

/// where the fields of a message go
pub(super) struct Lay<'a, C: reply::Carrier, H>(pub(super) reply::Out<'a, C, H>);

/// a message as its fields, behind its frame
struct Flat<'a, const N: usize>([crate::Field<'a>; N], u32);

impl<C: reply::Carrier, H: reply::Headers> crate::Sink for Lay<'_, C, H> {
    type Sent = reply::Sent;

    #[inline(always)]
    fn take<const N: usize>(self, fields: [crate::Field<'_>; N]) -> Result<reply::Sent, Self> {
        use crate::say::done::Done;
        let size = fields.iter().map(crate::Field::size).sum::<usize>();
        if size > frame::Frame::NEAR {
            return Err(self);
        }
        Ok(self.0.trailers(Done).write(Flat(fields, size as u32)))
    }
}

impl<const N: usize> reply::Body for Flat<'_, N> {
    const MEDIA: &'static reply::Media = &crate::MEDIA;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, front: impl write::Phrase) -> sark::Result<()> {
        let fields = self.0.each_ref().map(crate::Field::phrase);
        out.run((front, (frame::Frame::head(self.1), fields)));
        Ok(())
    }
}
