use crate::reply;
use o3::{
    data::{
        self,
        bytes::{self, write},
    },
    proof::{range, width},
};
use std::borrow;

pub(super) const NULL: &str = "null";

/// a value that is written as JSON, most often by `#[derive(sark::Encode)]`
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be written as JSON",
    label = "it, or a type in it, lacks `#[derive(sark::Encode)]`"
)]
pub trait Encode<M = ()> {
    /// how each value of this kind begins, joined with what stands in front when it is compiled
    const OPEN: &'static str = "";
    const CLOSE: &'static str = "";
    /// what a list of these goes out as: JSON, or bytes as they are
    const LIST: &'static reply::Media = &reply::JSON;
    /// no value of this kind is shorter
    const LEAST: usize = 0;

    /// writes the whole value
    fn encode(&self, out: &mut crate::json::Writer<'_>);

    /// this value is no shorter
    #[inline(always)]
    fn least(&self) -> usize {
        Self::LEAST
    }

    /// about so long, asked for each answer before it is written
    #[inline(always)]
    fn guess(&self) -> usize {
        self.least()
    }

    /// writes `head` and all but `OPEN` and `CLOSE`, and hands back an end that goes out with what follows
    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut crate::json::Writer<'_>,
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

#[diagnostic::do_not_recommend]
impl<T: width::Bitwidth> Encode for T
where
    [T]: reply::Numbers,
{
    const LIST: &'static reply::Media = <[T] as reply::Numbers>::MEDIA;
    const LEAST: usize = 1;

    #[inline(always)]
    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.number(*self);
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut crate::json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, T, P> {
        use o3::proof::decimal::Printer;
        (head, Printer::new(*self))
    }

    fn bytes(list: &[Self]) -> Option<&[u8]> {
        <[T] as reply::Numbers>::bytes(list)
    }

    fn own(list: Vec<Self>) -> Result<Vec<u8>, Vec<Self>> {
        <[T] as reply::Numbers>::own(list)
    }
}

impl Encode for bool {
    const LEAST: usize = 4;

    #[inline(always)]
    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.run(*self);
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut crate::json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, P> {
        (head, *self)
    }
}

impl<T: width::Bitwidth + Encode, C: range::Clause> Encode for range::Fitted<T, C> {
    const LEAST: usize = <T as Encode>::LEAST;

    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        self.get().encode(out);
    }
}

impl<T: width::Bitwidth, const N: usize> Encode for data::Decimal<T, N> {
    const LEAST: usize = 1;

    #[inline(always)]
    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.run(*self);
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut crate::json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, T, N, P> {
        (head, *self)
    }
}

impl Encode for f64 {
    const LEAST: usize = 1;

    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.float(*self);
    }
}

impl Encode for f32 {
    const LEAST: usize = 1;

    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        use o3::proof::decimal::Real;
        out.real(Real::single(*self));
    }
}

impl Encode for str {
    const OPEN: &'static str = "\"";
    const CLOSE: &'static str = "\"";
    const LEAST: usize = 2;

    #[inline(always)]
    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.string(self);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        Self::LEAST + self.len()
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut crate::json::Writer<'_>,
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
    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.string(self);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        Self::LEAST + self.len()
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut crate::json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, P> {
        (head, bytes::json::Text(self.as_str()))
    }
}

impl<'a> Encode for borrow::Cow<'a, str> {
    const OPEN: &'static str = "\"";
    const CLOSE: &'static str = "\"";
    const LEAST: usize = 2;

    #[inline(always)]
    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.string(self);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        Self::LEAST + self.len()
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut crate::json::Writer<'_>,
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
    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.run((("\"", bytes::json::Text(*self)), "\""));
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut crate::json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, 'a, P> {
        (head, bytes::json::Text(*self))
    }
}

impl Encode for () {
    const LEAST: usize = NULL.len();

    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        out.raw(NULL);
    }
}

impl<T> Encode for bytes::json::Raw<T>
where
    Self: bytes::json::Lend,
{
    #[inline(always)]
    fn encode(&self, out: &mut crate::json::Writer<'_>) {
        use o3::data::bytes::json::Lend as _;
        out.run(self.lend());
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut crate::json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, T, P> {
        use o3::data::bytes::json::Lend as _;
        (head, self.lend())
    }
}
