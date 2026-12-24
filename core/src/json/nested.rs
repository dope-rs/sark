use crate::json::{self, derive, encode, least};
use o3::data::bytes::write;

macro_rules! nested {
    ($of:ty => $whole:ty $(, $k:ident)?) => {
        impl<'a, T: json::Encode<$of> + ?Sized $(, $k)?> json::Encode<$whole> for &'a T {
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
            fn guess(&self) -> usize {
                T::guess(self)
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

        impl<T: json::Encode<$of> + ?Sized $(, $k)?> json::Encode<$whole> for Box<T> {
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
            fn guess(&self) -> usize {
                T::guess(self)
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

        impl<T: json::Encode<$of> $(, $k)?> json::Encode<$whole> for Option<T> {
            const LEAST: usize = if T::LEAST < encode::NULL.len() {
                T::LEAST
            } else {
                encode::NULL.len()
            };

            #[inline]
            fn encode(&self, out: &mut json::Writer<'_>) {
                let rest = self.field(out, "");
                out.run(rest);
            }

            #[inline(always)]
            fn least(&self) -> usize {
                self.as_ref().map_or(encode::NULL.len(), T::least)
            }

            #[inline(always)]
            fn guess(&self) -> usize {
                self.as_ref().map_or(encode::NULL.len(), T::guess)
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
                    None => (None, Some((head, encode::NULL))),
                }
            }
        }

        impl<T: json::Encode<$of> $(, $k)?> json::Encode<$whole> for [T] {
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
            fn guess(&self) -> usize {
                least::alike(self)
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

        impl<T: json::Encode<$of> $(, $k)?> json::Encode<$whole> for Vec<T> {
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
            fn guess(&self) -> usize {
                least::alike(self)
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

        impl<T: json::Encode<$of>, const N: usize $(, $k)?> json::Encode<$whole> for [T; N] {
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
            fn guess(&self) -> usize {
                least::alike(self)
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

        impl<T: json::Encode<$of>, I: Iterator<Item = T> + Clone $(, $k)?> json::Encode<$whole> for json::Each<I> {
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
