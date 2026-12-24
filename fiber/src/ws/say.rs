use dope_manifold::io;
use sark::reply;

type Space<'t> = io::Space<'t, io::Apart>;

pub trait Say<M>: Sized {
    fn say(self, space: Option<&mut Space<'_>>) -> sark::Result<Option<reply::Load>>;
}

impl Say<()> for sark_ws::Message<'_> {
    #[inline(always)]
    fn say(self, space: Option<&mut Space<'_>>) -> sark::Result<Option<reply::Load>> {
        use o3::data::bytes::write::Phrase as _;
        use sark::reply::Sheet;
        use sark_ws::frame::Kind;
        use std::borrow::Cow;
        let (kind, body) = match self {
            Self::Text(Cow::Borrowed(text)) => (Kind::Text, Cow::Borrowed(text.as_bytes())),
            Self::Text(Cow::Owned(text)) => (Kind::Text, Cow::Owned(text.into_bytes())),
            Self::Binary(bytes) => (Kind::Binary, bytes),
        };
        let head = kind.head(body.len());
        let mut sheet = space.map_or_else(Sheet::default, Sheet::from);
        match body {
            Cow::Owned(bytes) if sheet.spare() < head.size() + bytes.len() => {
                sheet.run(head);
                Ok(Some(match sheet.finish() {
                    None => bytes.into(),
                    Some(head) => [head.as_ref(), &bytes].concat().into(),
                }))
            }
            body => {
                sheet.run((head, &*body));
                Ok(sheet.finish())
            }
        }
    }
}

impl<M, T: sark::Response<M>> Say<(M,)> for T {
    #[inline(always)]
    fn say(self, space: Option<&mut Space<'_>>) -> sark::Result<Option<reply::Load>> {
        use crate::{flow::Piece, ws::head::Head};
        use std::cell::Cell;
        let lead = Cell::new(None);
        Piece::lay(self, Head(&lead), &lead, space)
    }
}
