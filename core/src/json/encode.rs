use crate::json::{self, derive, least};
use o3::{
    data::{
        self,
        bytes::{self, write},
    },
    proof::{decimal, range, width},
};
use std::num;

const NULL: &str = "null";

/// a value that is written as JSON, most often by `#[derive(sark::Encode)]`
pub trait Encode<M = ()> {
    /// how each value of this kind begins, joined with what stands in front when it is compiled
    const OPEN: &'static str = "";
    const CLOSE: &'static str = "";
    /// what a list of these goes out as: JSON, or bytes as they are
    const LIST: &'static crate::reply::Media = &crate::reply::JSON;
    /// no value of this kind is shorter
    const LEAST: usize = 0;

    /// writes the whole value
    fn encode(&self, out: &mut json::Writer<'_>);

    /// this value is no shorter
    #[inline(always)]
    fn least(&self) -> usize {
        Self::LEAST
    }

    /// writes `head` and all but `OPEN` and `CLOSE`, and hands back an end that goes out with what follows
    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, Self, M, P> {
        const {
            assert!(
                Self::OPEN.is_empty() && Self::CLOSE.is_empty(),
                "a kind with an OPEN or a CLOSE has a `field` of its own"
            );
        }
        out.run(head);
        self.encode(out);
        ""
    }

    /// a list of these as the bytes it is
    fn bytes(_: &[Self]) -> Option<&[u8]>
    where
        Self: Sized,
    {
        None
    }

    /// the same for a list that is given away
    fn own(list: Vec<Self>) -> Result<Vec<u8>, Vec<Self>>
    where
        Self: Sized,
    {
        Err(list)
    }
}

impl Encode for bool {
    const LEAST: usize = 4;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.run(*self);
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, P> {
        (head, *self)
    }
}

macro_rules! numbers {
    ($($t:ty $({ $($extra:item)* })?)*) => {$(
        impl Encode for $t {
            const LEAST: usize = 1;

            #[inline(always)]
            fn encode(&self, out: &mut json::Writer<'_>) {
                out.number(*self);
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                _: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, P> {
                (head, decimal::Printer::new(*self))
            }

            $($($extra)*)?
        }

        impl Encode for num::NonZero<$t> {
            const LEAST: usize = 1;

            #[inline(always)]
            fn encode(&self, out: &mut json::Writer<'_>) {
                out.number(self.get());
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                _: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, P> {
                (head, decimal::Printer::new(*self))
            }
        }
    )*};
}

numbers!(u8 {
    const LIST: &'static crate::reply::Media = &crate::reply::BYTES;

    fn bytes(list: &[Self]) -> Option<&[u8]> {
        Some(list)
    }

    fn own(list: Vec<Self>) -> Result<Vec<u8>, Vec<Self>> {
        Ok(list)
    }
} u16 u32 u64 u128 usize i8 i16 i32 i64 i128 isize);

impl<T: width::Bitwidth + Encode, C: range::Clause> Encode for range::Fitted<T, C> {
    const LEAST: usize = <T as Encode>::LEAST;

    fn encode(&self, out: &mut json::Writer<'_>) {
        self.get().encode(out);
    }
}

impl<T: width::Bitwidth, const N: usize> Encode for data::Decimal<T, N> {
    const LEAST: usize = 1;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.run(*self);
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, T, N, P> {
        (head, *self)
    }
}

impl Encode for f64 {
    const LEAST: usize = 1;

    fn encode(&self, out: &mut json::Writer<'_>) {
        out.float(*self);
    }
}

impl Encode for f32 {
    const LEAST: usize = 1;

    fn encode(&self, out: &mut json::Writer<'_>) {
        use o3::proof::decimal::Real;
        out.real(Real::single(*self));
    }
}

impl Encode for str {
    const OPEN: &'static str = "\"";
    const CLOSE: &'static str = "\"";
    const LEAST: usize = 2;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.string(self);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        Self::LEAST + self.len()
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, P> {
        (head, bytes::json::Text(self))
    }
}

impl Encode for String {
    const OPEN: &'static str = "\"";
    const CLOSE: &'static str = "\"";
    const LEAST: usize = 2;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.string(self);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        Self::LEAST + self.len()
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, P> {
        (head, bytes::json::Text(self.as_str()))
    }
}

impl<'a> Encode for std::borrow::Cow<'a, str> {
    const OPEN: &'static str = "\"";
    const CLOSE: &'static str = "\"";
    const LEAST: usize = 2;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.string(self);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        Self::LEAST + self.len()
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, 'a, P> {
        (head, bytes::json::Text(&**self))
    }
}

impl<'a> Encode for write::Unread<'a> {
    const OPEN: &'static str = "\"";
    const CLOSE: &'static str = "\"";
    const LEAST: usize = 2;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.run((("\"", bytes::json::Text(*self)), "\""));
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, 'a, P> {
        (head, bytes::json::Text(*self))
    }
}

macro_rules! nested {
    ($of:ty => $whole:ty $(, $k:ident)?) => {
        impl<'a, T: Encode<$of> + ?Sized $(, $k)?> Encode<$whole> for &'a T {
            const OPEN: &'static str = T::OPEN;
            const CLOSE: &'static str = T::CLOSE;
            const LEAST: usize = T::LEAST;

            #[inline(always)]
            fn encode(&self, out: &mut json::Writer<'_>) {
                T::encode(self, out);
            }

            #[inline(always)]
            fn least(&self) -> usize {
                T::least(self)
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                out: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, 'a, T, $($k,)? P> {
                T::field(self, out, head)
            }
        }

        impl<T: Encode<$of> + ?Sized $(, $k)?> Encode<$whole> for Box<T> {
            const OPEN: &'static str = T::OPEN;
            const CLOSE: &'static str = T::CLOSE;
            const LEAST: usize = T::LEAST;

            #[inline(always)]
            fn encode(&self, out: &mut json::Writer<'_>) {
                T::encode(self, out);
            }

            #[inline(always)]
            fn least(&self) -> usize {
                T::least(self)
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                out: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, T, $($k,)? P> {
                T::field(self, out, head)
            }
        }

        impl<T: Encode<$of> $(, $k)?> Encode<$whole> for Option<T> {
            const LEAST: usize = if T::LEAST < NULL.len() {
                T::LEAST
            } else {
                NULL.len()
            };

            #[inline]
            fn encode(&self, out: &mut json::Writer<'_>) {
                let rest = self.field(out, "");
                out.run(rest);
            }

            #[inline(always)]
            fn least(&self) -> usize {
                self.as_ref().map_or(NULL.len(), T::least)
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                out: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, T, $($k,)? P> {
                match self {
                    Some(value) => {
                        use crate::json::derive::{Close, Open};
                        let head = (head, Open::of(value));
                        (Some((value.field(out, head), Close::of(value))), None)
                    }
                    None => (None, Some((head, NULL))),
                }
            }
        }

        impl<T: Encode<$of> $(, $k)?> Encode<$whole> for [T] {
            const OPEN: &'static str = "[";
            const CLOSE: &'static str = "]";
            const LEAST: usize = 2;

            fn encode(&self, out: &mut json::Writer<'_>) {
                out.list(self);
            }

            fn least(&self) -> usize {
                least::items(self)
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                out: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, T, $($k,)? P> {
                out.items(head, self)
            }
        }

        impl<T: Encode<$of> $(, $k)?> Encode<$whole> for Vec<T> {
            const OPEN: &'static str = "[";
            const CLOSE: &'static str = "]";
            const LEAST: usize = 2;

            fn encode(&self, out: &mut json::Writer<'_>) {
                out.list(self);
            }

            fn least(&self) -> usize {
                least::items(self)
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                out: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, T, $($k,)? P> {
                out.items(head, self)
            }
        }

        impl<T: Encode<$of>, const N: usize $(, $k)?> Encode<$whole> for [T; N] {
            const OPEN: &'static str = "[";
            const CLOSE: &'static str = "]";
            const LEAST: usize = 2;

            fn encode(&self, out: &mut json::Writer<'_>) {
                out.list(self);
            }

            fn least(&self) -> usize {
                least::items(self)
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                out: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, T, N, $($k,)? P> {
                out.items(head, self)
            }
        }

        impl<T: Encode<$of>, I: Iterator<Item = T> + Clone $(, $k)?> Encode<$whole> for json::Each<I> {
            const OPEN: &'static str = "[";
            const CLOSE: &'static str = "]";
            const LEAST: usize = 2;

            fn encode(&self, out: &mut json::Writer<'_>) {
                out.list(self.0.clone());
            }

            #[inline(always)]
            fn least(&self) -> usize {
                least::list(self.0.size_hint().0, T::LEAST)
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                out: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, T, I, $($k,)? P> {
                out.items(head, self.0.clone())
            }
        }
    };
}

nested!(() => ());
nested!(derive::Mark<K> => derive::Mark<derive::Mark<K>>, K);

impl Encode for () {
    const LEAST: usize = NULL.len();

    fn encode(&self, out: &mut json::Writer<'_>) {
        out.raw(NULL);
    }
}

impl<T> Encode for bytes::json::Raw<T>
where
    Self: bytes::json::Lend,
{
    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        use o3::data::bytes::json::Lend as _;
        out.run(self.lend());
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, T, P> {
        use o3::data::bytes::json::Lend as _;
        (head, self.lend())
    }
}
