//! a tuple of up to eight, once for plain text and JSON: each part, its mark, and the mark of all that follows

use crate::{
    json::{self, derive},
    reply,
};
use o3::data::bytes::write;

macro_rules! tuples {
    ($first:ident $mark:ident $rest:ty $(, $at:tt $from:ident: $part:ident $sign:ident $then:ty)*) => {
        impl<$first: reply::Phrase, $($part: reply::Phrase),*> reply::Phrase for ($first, $($part),*) {
            const MOST: usize = $first::MOST$(.saturating_add($part::MOST))*;

            #[inline(always)]
            fn text(&self) -> impl write::Phrase {
                let text = self.0.text();
                $(let text = (text, self.$at.text());)*
                text
            }

            #[inline(always)]
            fn size(&self) -> usize {
                self.0.size()$( + self.$at.size())*
            }
        }

        impl<'a, W, $first, $mark, $($from, $part, $sign),*> crate::Decode<'a, W> for ($first, $($part),*)
        where
            W: derive::Whole<Parts = ($mark, $rest)>,
            ($mark, $rest): derive::Parts<Whole = W>,
            $first: crate::Decode<'a, $mark>,
            $(
                $from: derive::Whole<Parts = ($sign, $then)>,
                ($sign, $then): derive::Parts<Whole = $from>,
                $part: crate::Decode<'a, $sign>,
            )*
        {
            const INLINE: bool = true;

            #[inline]
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                from.place.open(b'[')?;
                let value = (
                    from.read::<$first, $mark>()?,
                    $({
                        from.place.step(b',')?;
                        from.read::<$part, $sign>()?
                    }),*
                );
                from.place.step(b']')?;
                from.place.room += 1;
                Ok(value)
            }
        }

        impl<W, $first, $mark, $($from, $part, $sign),*> crate::Encode<W> for ($first, $($part),*)
        where
            W: derive::Whole<Parts = ($mark, $rest)>,
            ($mark, $rest): derive::Parts<Whole = W>,
            $first: crate::Encode<$mark>,
            $(
                $from: derive::Whole<Parts = ($sign, $then)>,
                ($sign, $then): derive::Parts<Whole = $from>,
                $part: crate::Encode<$sign>,
            )*
        {
            const OPEN: &'static str = "[";
            const CLOSE: &'static str = "]";
            const LEAST: usize = 2 + $first::LEAST $(+ 1 + $part::LEAST)*;

            fn encode(&self, out: &mut json::Writer<'_>) {
                let run = self.field(out, "[");
                out.run((run, "]"));
            }

            #[inline(always)]
            fn least(&self) -> usize {
                2 + self.0.least() $(+ 1 + self.$at.least())*
            }

            #[inline(always)]
            fn field<'s, P: write::Phrase>(
                &'s self,
                out: &mut json::Writer<'_>,
                head: P,
            ) -> impl write::Phrase + use<'s, W, $first, $mark, $($from, $part, $sign,)* P> {
                use derive::{Close, Open};
                let run = (self.0.field(out, (head, Open::of(&self.0))), Close::of(&self.0));
                $(
                    let run = ((run, ","), Open::of(&self.$at));
                    let run = (self.$at.field(out, run), Close::of(&self.$at));
                )*
                run
            }
        }
    };
}

tuples!(A I ());
tuples!(A I R, 1 R: B J ());
tuples!(A I R, 1 R: B J S, 2 S: C K ());
tuples!(A I R, 1 R: B J S, 2 S: C K T, 3 T: D L ());
tuples!(A I R, 1 R: B J S, 2 S: C K T, 3 T: D L U, 4 U: E M ());
tuples!(A I R, 1 R: B J S, 2 S: C K T, 3 T: D L U, 4 U: E M V, 5 V: F N ());
tuples!(A I R, 1 R: B J S, 2 S: C K T, 3 T: D L U, 4 U: E M V, 5 V: F N X, 6 X: G O ());
tuples!(A I R, 1 R: B J S, 2 S: C K T, 3 T: D L U, 4 U: E M V, 5 V: F N X, 6 X: G O Y, 7 Y: H Q ());
