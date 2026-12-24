use crate::json::{self, derive};
use o3::data::bytes::write;

macro_rules! tuples {
    ($($whole:ty: ($first:ident $of:ty $(, $t:ident $at:tt $rest:ty)*) $($k:ident)*;)*) => {$(
        impl<'a, $first, $($t,)* $($k),*> crate::Decode<'a, $whole> for ($first, $($t),*)
        where
            $first: crate::Decode<'a, $of>,
            $($t: crate::Decode<'a, $rest>,)*
        {
            const INLINE: bool = true;

            #[inline]
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                from.place.open(b'[')?;
                let value = (
                    from.read::<$first, $of>()?,
                    $({
                        from.place.step(b',')?;
                        from.read::<$t, $rest>()?
                    }),*
                );
                from.place.step(b']')?;
                from.place.room += 1;
                Ok(value)
            }
        }

        impl<$first, $($t,)* $($k),*> crate::Encode<$whole> for ($first, $($t),*)
        where
            $first: crate::Encode<$of>,
            $($t: crate::Encode<$rest>,)*
        {
            const OPEN: &'static str = "[";
            const CLOSE: &'static str = "]";
            const LEAST: usize = 2 + $first::LEAST $(+ 1 + $t::LEAST)*;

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
            ) -> impl write::Phrase + use<'s, $first, $($t,)* $($k,)* P> {
                use derive::{Close, Open};
                let run = (self.0.field(out, (head, Open::of(&self.0))), Close::of(&self.0));
                $(
                    let run = ((run, ","), Open::of(&self.$at));
                    let run = (self.$at.field(out, run), Close::of(&self.$at));
                )*
                run
            }
        }
    )*};
}

tuples! {
    (): (A ());
    derive::Mark<(derive::Mark<K>,)>: (A derive::Mark<K>) K;
    (): (A (), B 1 ());
    derive::Mark<(derive::Mark<K>, L)>: (A derive::Mark<K>, B 1 L) K L;
    derive::Mark<((), derive::Mark<K>)>: (A (), B 1 derive::Mark<K>) K;
    (): (A (), B 1 (), C 2 ());
    derive::Mark<(derive::Mark<K>, L, M)>: (A derive::Mark<K>, B 1 L, C 2 M) K L M;
    derive::Mark<((), derive::Mark<K>, L)>: (A (), B 1 derive::Mark<K>, C 2 L) K L;
    derive::Mark<((), (), derive::Mark<K>)>: (A (), B 1 (), C 2 derive::Mark<K>) K;
    (): (A (), B 1 (), C 2 (), D 3 ());
    derive::Mark<(derive::Mark<K>, L, M, N)>: (A derive::Mark<K>, B 1 L, C 2 M, D 3 N) K L M N;
    derive::Mark<((), derive::Mark<K>, L, M)>: (A (), B 1 derive::Mark<K>, C 2 L, D 3 M) K L M;
    derive::Mark<((), (), derive::Mark<K>, L)>: (A (), B 1 (), C 2 derive::Mark<K>, D 3 L) K L;
    derive::Mark<((), (), (), derive::Mark<K>)>: (A (), B 1 (), C 2 (), D 3 derive::Mark<K>) K;
}
