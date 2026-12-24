use crate::json::{self, derive};
use o3::data::bytes::write;
use std::marker;

/// a member that is always this word
pub struct Is<K>(marker::PhantomData<K>);

impl<K> Is<K> {
    pub const NEW: Self = Self(marker::PhantomData);
}

impl<'a, K: derive::Piece> crate::Decode<'a> for Is<K> {
    const INLINE: bool = true;

    #[inline(always)]
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        use crate::json::derive::Steps;
        let mut way = Steps(&mut *from);
        way.blanks();
        if way.is_word(K::TEXT) {
            return Ok(Self::NEW);
        }
        let mut apart = from.clone();
        let read = spelled::<K>(&mut apart);
        *from = apart;
        read.map(|()| Self::NEW)
    }
}

#[cold]
#[inline(never)]
fn spelled<K: derive::Piece>(from: &mut json::Reader<'_>) -> Result<(), json::Error> {
    use crate::request::Invalid;
    let word = from.string()?;
    if json::Writer::text(&*word).is_ok_and(|text| text == K::TEXT) {
        return Ok(());
    }
    Err(from.fail(Invalid::Unknown))
}

impl<K: derive::Piece> crate::Encode for Is<K> {
    const OPEN: &'static str = K::TEXT;
    const LEAST: usize = K::TEXT.len();

    fn encode(&self, out: &mut json::Writer<'_>) {
        out.raw(K::TEXT);
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        _: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, K, P> {
        head
    }
}
