use crate::{json::derive, reply};
use o3::data::bytes::write;

pub(in crate::reply) struct Json<'a, T: ?Sized>(pub(in crate::reply) &'a T);

impl<M, T: crate::Encode<M> + ?Sized> reply::Body<M> for Json<'_, T> {
    const MEDIA: &'static reply::Media = &reply::JSON;
    const CODINGS: [crate::head::Coding; 3] = [
        crate::head::Coding::Brotli,
        crate::head::Coding::Gzip,
        crate::head::Coding::Plain,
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

macro_rules! values {
    ([$($given:tt)*] $t:ty, $mark:ty) => {
        impl<$($given)*> reply::Body<$mark> for $t {
            const MEDIA: &'static reply::Media = &reply::JSON;

            #[inline(always)]
            fn write(
                self,
                out: &mut reply::Sheet<'_>,
                head: impl write::Phrase,
            ) -> crate::Result<()> {
                out.json(&self, head)
            }

            #[inline(always)]
            fn least(&self) -> usize {
                crate::Encode::least(self)
            }

            #[inline(always)]
            fn guess(&self) -> usize {
                crate::Encode::guess(self)
            }
        }

        impl<$($given)*> crate::Response<$mark> for $t {
            fn send<C: reply::Carrier, H: reply::Headers>(
                self,
                out: reply::Out<'_, C, H>,
            ) -> reply::Sent {
                out.json(&self)
            }
        }
    };
    ($($t:ty)*) => { $(values!([] $t, ());)* };
}

values!([M, T: crate::Encode<derive::Row<M>>] T, derive::Row<M>);
values!([M, T: crate::Encode<derive::Rows<M>>] T, derive::Rows<M>);
values!(bool f32 f64 u8 u16 u32 u64 u128 usize i8 i16 i32 i64 i128 isize);
