use crate::flow::left;
use o3::data::bytes::write;
use sark::reply;

/// a piece of a body: it has no head, for that of its answer goes out before it
///
/// ```
/// #[dope_fiber::fiber]
/// async fn squares(count: u32, mut out: fiber::Stream) -> sark::Result<()> {
///     out.send("number,square\n").await?;
///     for n in 0..count {
///         out.send(format!("{n},{}\n", n * n)).await?;
///     }
///     Ok(())
/// }
/// ```
///
/// ```compile_fail,E0277
/// fn created(out: &mut fiber::Stream) {
///     let _sent = out.send((sark::Status::CREATED, "number,square\n"));
/// }
/// ```
///
/// ```compile_fail,E0277
/// fn fresh(events: &mut fiber::Events, headers: impl sark::reply::Headers) {
///     let _sent = events.send((headers, "news"));
/// }
/// ```
///
/// ```compile_fail,E0277
/// fn missing(peer: fiber::ws::Sender<'_>) {
///     let _sent = peer.send(sark::Status::NOT_FOUND);
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is no piece of a body",
    label = "a status, headers and cookies stand in the head of an answer, which goes out before its pieces",
    note = "a whole answer has them in front of its body: `(status, headers, body)`",
    note = "a value that may be missing is sent once it is there: `send(value?)`",
    note = "a type of your own is a piece by `#[derive(sark::Encode)]`, as JSON, or by `impl sark::reply::Body`"
)]
pub trait Piece<M>: Sized {
    fn media(&self) -> &'static reply::Media;

    /// how long it is, if that is known before it is written
    fn size(&self) -> Option<usize>;

    /// writes it behind `head`; a long text of its own comes back as it is, to go behind the sheet
    fn write(
        self,
        out: &mut reply::Sheet<'_>,
        head: impl write::Phrase,
    ) -> sark::Result<Option<reply::Load>>;
}

#[diagnostic::do_not_recommend]
impl<M, T: reply::Body<M>> Piece<(M,)> for T {
    #[inline(always)]
    fn media(&self) -> &'static reply::Media {
        T::MEDIA
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        reply::Body::size(self)
    }

    #[inline(always)]
    fn write(
        self,
        out: &mut reply::Sheet<'_>,
        head: impl write::Phrase,
    ) -> sark::Result<Option<reply::Load>> {
        match self.own() {
            Ok(text) => Ok(left::Left::keep(text, out, head)),
            Err(body) => reply::Body::write(body, out, head).map(|()| None),
        }
    }
}

impl Piece<()> for sark_ws::Message<'_> {
    #[inline(always)]
    fn media(&self) -> &'static reply::Media {
        use sark::reply::{BYTES, PLAIN};
        match self {
            Self::Text(_) => &PLAIN,
            Self::Binary(_) => &BYTES,
        }
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        Some(self.bytes().len())
    }

    #[inline(always)]
    fn write(
        self,
        out: &mut reply::Sheet<'_>,
        head: impl write::Phrase,
    ) -> sark::Result<Option<reply::Load>> {
        use std::borrow::Cow;
        let text = match self {
            Self::Text(Cow::Borrowed(text)) => Cow::Borrowed(text.as_bytes()),
            Self::Text(Cow::Owned(text)) => Cow::Owned(text.into_bytes()),
            Self::Binary(bytes) => bytes,
        };
        Ok(match text {
            Cow::Borrowed(bytes) => {
                out.run((head, bytes));
                None
            }
            Cow::Owned(bytes) => left::Left::keep(bytes, out, head),
        })
    }
}
