use crate::{
    json::{self, derive, judged},
    request,
};
use o3::{
    data::{self, bytes},
    proof::{range, width},
};
use std::num;

/// a value that is read out of JSON, most often by `#[derive(sark::Decode)]`
pub trait Decode<'a, M = ()>: Sized {
    /// read in place; any other kind gets a copy of the reader, so that its caller's own stays in registers
    const INLINE: bool = false;

    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error>;

    /// the same for the last member of a record: a flag is told there without a branch
    #[inline(always)]
    fn last(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        Self::decode(from)
    }

    /// what a member is that does not stand in its object
    fn missing() -> Result<Self, request::Invalid> {
        Err(request::Invalid::Missing)
    }
}

macro_rules! numbers {
    ($($t:ty)*) => {$(
        impl<'a> Decode<'a> for $t {
            const INLINE: bool = true;

            #[inline(always)]
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                from.number()
            }
        }
        impl<'a> Decode<'a> for num::NonZero<$t> {
            const INLINE: bool = true;

            #[inline(always)]
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                from.number()
            }
        }
    )*};
}

numbers!(u8 u16 u32 u64 u128 usize i8 i16 i32 i64 i128 isize);

impl<'a, T: width::Bitwidth + Decode<'a>, C: range::Clause> Decode<'a> for range::Fitted<T, C> {
    const INLINE: bool = T::INLINE;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        Self::try_new(T::decode(from)?).map_err(|_outside| from.fail(request::Invalid::Range))
    }
}

impl<'a, T: width::Bitwidth, const N: usize> Decode<'a> for data::Decimal<T, N> {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        from.decimal()
    }
}

impl<'a> Decode<'a> for bool {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        from.boolean()
    }

    #[inline(always)]
    fn last(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        match from.place.either() {
            Some(value) => Ok(value),
            None => from.boolean(),
        }
    }
}

impl<'a> Decode<'a> for f64 {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        from.float()
    }
}

impl Decode<'_> for f32 {
    fn decode(from: &mut json::Reader<'_>) -> Result<Self, json::Error> {
        let value = from.place.digits()?.parse().ok();
        value
            .filter(|value: &f32| value.is_finite())
            .ok_or_else(|| from.fail(request::Invalid::Range))
    }
}

impl<'a> Decode<'a> for String {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        match from.string() {
            Ok(text) => Ok(text.into_owned()),
            Err(error) => Err(error),
        }
    }
}

impl<'a: 'b, 'b> Decode<'a> for std::borrow::Cow<'b, str> {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        from.string()
    }
}

impl<'a: 'b, 'b> Decode<'a> for &'b str {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        match from.string() {
            Ok(std::borrow::Cow::Borrowed(text)) => Ok(text),
            Ok(std::borrow::Cow::Owned(_)) => Err(from.fail(request::Invalid::Escape)),
            Err(error) => Err(error),
        }
    }
}

macro_rules! nested {
    ($of:ty => $whole:ty $(, $k:ident)?) => {
        impl<'a, T: Decode<'a, $of> $(, $k)?> Decode<'a, $whole> for Option<T> {
            const INLINE: bool = true;

            #[inline(always)]
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                if from.is_null() {
                    Ok(None)
                } else {
                    match from.read() {
                        Ok(value) => Ok(Some(value)),
                        Err(error) => Err(error),
                    }
                }
            }

            fn missing() -> Result<Self, request::Invalid> {
                Ok(None)
            }
        }

        impl<'a, T: Decode<'a, $of> $(, $k)?> Decode<'a, $whole> for Result<T, json::Error> {
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                let mut near = from.clone();
                let value = near.read();
                from.skip()?;
                Ok(match value {
                    Ok(value) if near.place.at == from.place.at => Ok(value),
                    Err(error) if !error.cause.is_broken() => Err(error),
                    Ok(_) | Err(_) => Err(near.fail(request::Invalid::Type)),
                })
            }

            fn missing() -> Result<Self, request::Invalid> {
                T::missing().map(Ok)
            }
        }

        impl<'a, T: Decode<'a, $of> $(, $k)?> Decode<'a, $whole> for Box<T> {
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                match from.read() {
                    Ok(value) => Ok(Self::new(value)),
                    Err(error) => Err(error),
                }
            }

            fn missing() -> Result<Self, request::Invalid> {
                T::missing().map(Self::new)
            }
        }

        impl<'a, T: Decode<'a, $of> $(, $k)?> Decode<'a, $whole> for Vec<T> {
            const INLINE: bool = true;

            #[inline(always)]
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                let mut items = Self::new();
                let mut list = match from.list() {
                    Ok(list) => list,
                    Err(error) => return Err(error),
                };
                loop {
                    match list.item() {
                        Ok(Some(value)) => match value.read() {
                            Ok(item) => {
                                if items.len() == items.capacity() {
                                    use crate::json::read::grown;
                                    let (left, had) = (value.place.left, items.len());
                                    let Some(left) = grown::<T>(left, had) else {
                                        return Err(value.fail(request::Invalid::Room));
                                    };
                                    value.place.left = left;
                                }
                                items.push(item);
                            }
                            Err(error) => return Err(error),
                        },
                        Ok(None) => return Ok(items),
                        Err(error) => return Err(error),
                    }
                }
            }
        }

        impl<'a, T: Decode<'a, $of>, const N: usize $(, $k)?> Decode<'a, $whole> for [T; N] {
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                let mut list = from.list()?;
                let mut items = Vec::with_capacity(N);
                while let Some(value) = list.item()? {
                    if items.len() == N {
                        return Err(value.fail(request::Invalid::Long));
                    }
                    items.push(value.read()?);
                }
                items
                    .try_into()
                    .map_err(|_short| from.fail(request::Invalid::Type))
            }
        }
    };
}

nested!(() => ());
nested!(derive::Mark<K> => derive::Mark<derive::Mark<K>>, K);

impl<'a> Decode<'a> for () {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        if from.is_null() {
            Ok(())
        } else {
            Err(from.fail(request::Invalid::Type))
        }
    }
}

impl<'a: 'b, 'b> Decode<'a> for bytes::json::Raw<&'b str> {
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        Ok(judged::Judged(from.part()?).into())
    }
}

impl<'a> Decode<'a> for bytes::json::Raw<String> {
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        Ok(judged::Judged(from.part()?.to_owned()).into())
    }
}
