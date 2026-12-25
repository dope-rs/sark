use crate::json::{self, derive};
use o3::{
    data::bytes::{self, write},
    store,
};
use std::marker;

/// marks a type that o3's `Str` is made of, or that is made of it: it stands as a text
pub struct Text<B>(marker::PhantomData<B>);

#[diagnostic::do_not_recommend]
impl<T, B: store::Steady> crate::Encode<derive::Mark<Text<B>>> for T
where
    bytes::text::Str<B>: for<'a> From<&'a T>,
{
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.string(bytes::text::Str::<B>::from(self).as_ref());
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, T, B, P> {
        use o3::data::bytes::json::Quote;
        out.run((head, Quote(bytes::text::Str::<B>::from(self).as_ref())));
        ""
    }
}

#[diagnostic::do_not_recommend]
impl<'a, T> crate::Decode<'a, derive::Mark<Text<()>>> for T
where
    T: for<'x> TryFrom<bytes::text::Str<&'x [u8]>>,
{
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        use crate::request::Invalid;
        let text = from.string()?;
        bytes::text::Str::from(&*text)
            .try_into()
            .map_err(|_cause| from.fail(Invalid::Type))
    }
}
