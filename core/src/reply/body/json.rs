use crate::{head, reply};
use o3::data::bytes::write;

pub(in crate::reply) struct Json<'a, T: ?Sized>(pub(in crate::reply) &'a T);

impl<M, T: crate::Encode<M> + ?Sized> reply::Body<M> for Json<'_, T> {
    const MEDIA: &'static reply::Media = &reply::JSON;
    const CODINGS: [head::Coding; 3] = [
        head::Coding::Brotli,
        head::Coding::Gzip,
        head::Coding::Plain,
    ];

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        out.json(self.0, head)
    }

    #[inline(always)]
    fn least(&self) -> usize {
        self.0.least()
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        self.0.guess()
    }

    fn parts(&self, out: &mut reply::Sheet<'_>) -> Option<crate::Result<()>> {
        Some(out.json(self.0, ""))
    }
}
