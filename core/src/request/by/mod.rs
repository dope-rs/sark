use crate::{head, reply, request};
use std::{borrow, marker};

mod crumb;
pub(super) mod digits;
pub(super) mod letters;
pub(super) mod silent;
pub(super) mod word;

/// autoref picks the first fit for each method, inherent then Digits, Letters or Silent
pub struct By<T>(marker::PhantomData<T>);

impl<T> By<T> {
    pub const NEW: Self = Self(marker::PhantomData);
}

/// a temporary, that the fallback can borrow mutably
impl<T> Default for By<T> {
    fn default() -> Self {
        Self::NEW
    }
}

impl<T> By<T>
where
    [T]: reply::Numbers,
{
    pub const NUMBER: bool = true;
}

impl<T> By<Option<T>>
where
    [T]: reply::Numbers,
{
    pub const NUMBER: bool = true;
}

impl By<bool> {
    #[inline(always)]
    pub fn read<'a, S: request::Source<'a>>(self, slot: &mut head::Slot<bool>, source: &mut S) {
        *slot = match source.flag() {
            Some(is) => head::Slot::Good(is),
            None => {
                use crate::request::Std;
                source.late::<bool, Std>()
            }
        };
    }
}

impl<'a> By<borrow::Cow<'a, str>> {
    #[inline(always)]
    pub fn put(self, slot: &mut head::Slot<borrow::Cow<'a, str>>, text: request::Text<'a>) {
        match text.word() {
            Some(word) => slot.put(Ok(borrow::Cow::Borrowed(word))),
            None => late::<_, ()>(slot, text),
        }
    }

    #[inline(always)]
    pub fn read<S: request::Source<'a>>(
        self,
        slot: &mut head::Slot<borrow::Cow<'a, str>>,
        source: &mut S,
    ) {
        let Some((word, bytes)) = source.field() else {
            return;
        };
        *slot = if word.len() == bytes.len() {
            head::Slot::Good(borrow::Cow::Borrowed(word))
        } else {
            use crate::request::{Code, text};
            text::word::<{ Code::FORM }>(word, bytes).into()
        };
    }

    #[inline(always)]
    pub fn piece<const BLANK: bool>(
        self,
        text: &'a [u8],
        name: &[u8],
    ) -> Option<request::Text<'a>> {
        use crate::request::by::crumb::piece;
        piece::<BLANK, true>(text, name)
    }
}

#[cold]
#[inline(never)]
fn late<'a, T: request::Param<'a, M>, M>(slot: &mut head::Slot<T>, text: request::Text<'a>) {
    slot.put(text.parse());
}
