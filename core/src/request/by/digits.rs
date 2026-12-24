use crate::{
    head,
    request::{self, by},
};
use o3::proof::width;

pub trait Digits<'a, M> {
    type Out;

    fn put(self, slot: &mut head::Slot<Self::Out>, text: request::Text<'a>);

    /// the value of the pair in front into its slot, which is free
    fn read<S: request::Source<'a>>(self, slot: &mut head::Slot<Self::Out>, source: &mut S);

    fn parse(self, text: request::Text<'a>) -> Result<Self::Out, request::Invalid>;

    fn part(self, part: request::Part<'a>) -> Result<Self::Out, request::Invalid>;
}

impl<'a, M, T> Digits<'a, (M,)> for request::By<T>
where
    T: width::Bitwidth + request::Param<'a, M>,
    T::Naked: TryFrom<i64>,
{
    type Out = T;

    #[inline(always)]
    fn put(self, slot: &mut head::Slot<T>, text: request::Text<'a>) {
        match number(text.raw()) {
            Some(number) => slot.put(Ok(number)),
            None => by::late::<T, M>(slot, text),
        }
    }

    #[inline(always)]
    fn read<S: request::Source<'a>>(self, slot: &mut head::Slot<T>, source: &mut S) {
        *slot = match source.number() {
            Some(number) => head::Slot::Good(number),
            None => source.late::<T, M>(),
        };
    }

    #[inline(always)]
    fn parse(self, text: request::Text<'a>) -> Result<T, request::Invalid> {
        if let Some(number) = number(text.raw()) {
            return Ok(number);
        }
        match text {
            request::Text::Coded(bytes, code) => other(bytes, code),
            request::Text::Plain(word) => plain(word),
        }
    }

    #[inline(always)]
    fn part(self, part: request::Part<'a>) -> Result<T, request::Invalid> {
        match part {
            request::Part::Text(text) => self.parse(request::Text::new(text, request::Code::Path)),
            request::Part::Number(number) => naked(number).ok_or(request::Invalid::Type),
        }
    }
}

impl<'a, M, T> Digits<'a, request::Of<M>> for request::By<Option<T>>
where
    T: width::Bitwidth + request::Param<'a, M>,
    T::Naked: TryFrom<i64>,
{
    type Out = Option<T>;

    #[inline(always)]
    fn put(self, slot: &mut head::Slot<Option<T>>, text: request::Text<'a>) {
        match number(text.raw()) {
            Some(number) => slot.put(Ok(Some(number))),
            None => by::late::<Option<T>, request::Of<M>>(slot, text),
        }
    }

    #[inline(always)]
    fn read<S: request::Source<'a>>(self, slot: &mut head::Slot<Option<T>>, source: &mut S) {
        *slot = match source.number() {
            Some(number) => head::Slot::Good(Some(number)),
            None => source.late::<Option<T>, request::Of<M>>(),
        };
    }

    #[inline(always)]
    fn parse(self, text: request::Text<'a>) -> Result<Option<T>, request::Invalid> {
        request::By::<T>::NEW.parse(text).map(Some)
    }

    #[inline(always)]
    fn part(self, part: request::Part<'a>) -> Result<Option<T>, request::Invalid> {
        request::By::<T>::NEW.part(part).map(Some)
    }
}

#[cold]
fn other<'a, T: request::Param<'a, M>, M>(
    bytes: &'a [u8],
    code: request::Code,
) -> Result<T, request::Invalid> {
    request::Text::new(bytes, code).parse()
}

#[cold]
fn plain<'a, T: request::Param<'a, M>, M>(word: &'a str) -> Result<T, request::Invalid> {
    request::Text::Plain(word).parse()
}

/// a whole number, spelled as in nearly every request
#[inline(always)]
fn number<T: width::Bitwidth>(text: &[u8]) -> Option<T> {
    use o3::proof::decimal::{Entire, Liberal, Minus, Parsing};
    Parsing::<T, Minus, Liberal, Entire>::parse(text).ok()
}

#[inline(always)]
fn naked<T: width::Bitwidth>(number: i64) -> Option<T>
where
    T::Naked: TryFrom<i64>,
{
    T::try_from(T::Naked::try_from(number).ok()?).ok()
}
