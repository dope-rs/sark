use crate::{head, request};

pub trait Letters<'a, M> {
    type Out;

    fn put(self, slot: &mut head::Slot<Self::Out>, text: request::Text<'a>);

    fn piece<const BLANK: bool>(self, text: &'a [u8], name: &[u8]) -> Option<request::Text<'a>>;

    fn read<S: request::Source<'a>>(self, slot: &mut head::Slot<Self::Out>, source: &mut S);

    fn parse(self, text: request::Text<'a>) -> Result<Self::Out, request::Invalid>;

    fn part(self, part: request::Part<'a>) -> Result<Self::Out, request::Invalid>;
}

impl<'a, M, T: request::Param<'a, M>> Letters<'a, M> for &request::By<T> {
    type Out = T;

    #[inline(always)]
    fn put(self, slot: &mut head::Slot<T>, text: request::Text<'a>) {
        slot.put(text.parse());
    }

    #[inline(always)]
    fn piece<const BLANK: bool>(self, text: &'a [u8], name: &[u8]) -> Option<request::Text<'a>> {
        use crate::request::by::crumb::piece;
        piece::<BLANK, false>(text, name)
    }

    #[inline(always)]
    fn read<S: request::Source<'a>>(self, slot: &mut head::Slot<T>, source: &mut S) {
        if let Some(text) = source.value() {
            *slot = text.parse().into();
        }
    }

    #[inline(always)]
    fn parse(self, text: request::Text<'a>) -> Result<T, request::Invalid> {
        text.parse()
    }

    #[inline(always)]
    fn part(self, part: request::Part<'a>) -> Result<T, request::Invalid> {
        use crate::request::Code;
        T::parse(request::Text::new(part.text(), Code::Path))
    }
}
