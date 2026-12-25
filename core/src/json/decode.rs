use crate::{json::judged, reply, request};
use o3::{
    data::{self, bytes},
    proof::{range, width},
};
use std::borrow;

/// a value that is read out of JSON, most often by `#[derive(sark::Decode)]`
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be read out of JSON",
    label = "it, or a type in it, lacks `#[derive(sark::Decode)]`"
)]
pub trait Decode<'a, M = ()>: Sized {
    /// read in place; any other kind gets a copy of the reader, so that its caller's own stays in registers
    const INLINE: bool = false;

    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error>;

    /// the same for the last member of a record: a flag is told there without a branch
    #[inline(always)]
    fn last(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        Self::decode(from)
    }

    /// what a member is that does not stand in its object
    fn missing() -> Result<Self, request::Invalid> {
        Err(request::Invalid::Missing)
    }
}

#[diagnostic::do_not_recommend]
impl<'a, T: width::Bitwidth> Decode<'a> for T
where
    [T]: reply::Numbers,
{
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        from.number()
    }
}

impl<'a, T: width::Bitwidth + Decode<'a>, C: range::Clause> Decode<'a> for range::Fitted<T, C> {
    const INLINE: bool = T::INLINE;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        Self::try_new(T::decode(from)?).map_err(|_outside| from.fail(request::Invalid::Range))
    }
}

impl<'a, T: width::Bitwidth, const N: usize> Decode<'a> for data::Decimal<T, N> {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        from.decimal()
    }
}

impl<'a> Decode<'a> for bool {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        from.boolean()
    }

    #[inline(always)]
    fn last(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        match from.place.either() {
            Some(value) => Ok(value),
            None => from.boolean(),
        }
    }
}

impl<'a> Decode<'a> for f64 {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        from.float()
    }
}

impl Decode<'_> for f32 {
    fn decode(from: &mut crate::json::Reader<'_>) -> Result<Self, crate::json::Error> {
        let value = from.place.digits()?.parse().ok();
        value
            .filter(|value: &f32| value.is_finite())
            .ok_or_else(|| from.fail(request::Invalid::Range))
    }
}

impl<'a> Decode<'a> for String {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        match from.string() {
            Ok(text) => Ok(text.into_owned()),
            Err(error) => Err(error),
        }
    }
}

impl<'a: 'b, 'b> Decode<'a> for borrow::Cow<'b, str> {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        from.string()
    }
}

impl<'a: 'b, 'b> Decode<'a> for &'b str {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        match from.string() {
            Ok(borrow::Cow::Borrowed(text)) => Ok(text),
            Ok(borrow::Cow::Owned(_)) => Err(from.fail(request::Invalid::Escape)),
            Err(error) => Err(error),
        }
    }
}

impl<'a> Decode<'a> for () {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        if from.is_null() {
            Ok(())
        } else {
            Err(from.fail(request::Invalid::Type))
        }
    }
}

impl<'a: 'b, 'b> Decode<'a> for bytes::json::Raw<&'b str> {
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        Ok(judged::Judged(from.part()?).into())
    }
}

impl<'a> Decode<'a> for bytes::json::Raw<String> {
    fn decode(from: &mut crate::json::Reader<'a>) -> Result<Self, crate::json::Error> {
        Ok(judged::Judged(from.part()?.to_owned()).into())
    }
}
