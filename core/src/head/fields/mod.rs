use crate::{head, request};
use std::ops;

pub(super) mod held;
pub(super) mod later;
pub(super) mod own;
pub(super) mod reads;
pub(super) mod slot;

#[diagnostic::on_unimplemented(
    message = "`{Self}` does not say where it comes from in a request",
    label = "name its place: a `:name` in the path, `#[query]`, `#[header(\"..\")]`, `#[body]`, `#[form]` or `#[json]`"
)]
pub trait Fields<'a> {
    /// the headers, the cookies and the pairs of the query that it asks for
    const NAMES: head::List = head::List::NONE;
    const COOKIES: head::List = head::List::NONE;
    const QUERY: head::List = head::List::NONE;
    /// it wants nothing of a query but numbers
    const NUMBERS: bool = false;
    /// it looks at the lines of the head itself
    const LINES: bool = false;

    type Slots: Default;
    type Held: head::Held<Self::Slots>;

    fn hold(slots: Self::Slots) -> Option<Self::Held> {
        head::Held::hold(slots)
    }

    fn give(held: Self::Held) -> Self::Slots {
        head::Held::give(held)
    }

    fn file(_: &mut Self::Slots, _: usize, _: request::Text<'a>) {}

    /// one line, to all who asked for it
    fn line(slots: &mut Self::Slots, name: &[u8], value: &'a [u8]) {
        use crate::{head::Known, request::Code};
        let names = const {
            use crate::head::Host;
            &Self::NAMES.without(Host::NAME)
        };
        let text = request::Text::new(name, Code::Line);
        let mut at = 0;
        while let Some(found) = names.find(text, at) {
            Self::file(slots, found, request::Text::new(value, Code::Line));
            at = found + 1;
        }
        if !Self::COOKIES.is_empty() && Known::Cookie.is_named(name) {
            Self::crumbs(slots, value);
        }
    }

    /// the cookie in front, behind a blank or not; a break when each name has its value
    fn crumb<const BLANK: bool>(_: &mut Self::Slots, _: &'a [u8]) -> ops::ControlFlow<()> {
        ops::ControlFlow::Break(())
    }

    /// a `Cookie` line, crumb by crumb, until every name is found
    #[inline(always)]
    fn crumbs(slots: &mut Self::Slots, line: &'a [u8]) {
        const PART: u128 = !(1 << b';');
        const WIDTH: usize = 64;
        if Self::COOKIES.is_empty() || Self::crumb::<false>(slots, line).is_break() {
            return;
        }
        let mut from = 0;
        while from < line.len() {
            use o3::data::bytes::scan::Class;
            let mut bits = Class::<PART, false>::marks(line, from);
            while bits != 0 {
                let at = from + bits.trailing_zeros() as usize + 1;
                bits &= bits - 1;
                let line = line.get(at..).unwrap_or_default();
                if Self::crumb::<true>(slots, line).is_break() {
                    return;
                }
            }
            from += WIDTH;
        }
    }

    /// asks for each of its names of a query once, in its order, and takes the pairs that stand so
    fn pairs<S: request::Source<'a>>(_: &mut Self::Slots, _: &mut S) {}

    /// takes the value of the name at this place of `QUERY`
    fn answer<S: request::Source<'a>>(_: &mut Self::Slots, _: usize, _: &mut S) {}

    /// has each name of `QUERY` its value
    fn is_full(_: &Self::Slots) -> bool {
        Self::QUERY.is_empty()
    }
}

impl Fields<'_> for () {
    const NUMBERS: bool = true;

    type Slots = ();
    type Held = head::Own<()>;
}

impl<'a, T> Fields<'a> for Result<T, request::Wrong>
where
    T: Fields<'a, Slots = <T as request::Pairs<'a>>::Slots> + request::Pairs<'a>,
{
    const QUERY: head::List = <T as Fields<'a>>::QUERY;
    const NUMBERS: bool = <T as Fields<'a>>::NUMBERS;

    type Slots = <T as request::Pairs<'a>>::Slots;
    type Held = <T as Fields<'a>>::Held;

    #[inline(always)]
    fn pairs<S: request::Source<'a>>(slots: &mut Self::Slots, source: &mut S) {
        <T as Fields<'a>>::pairs(slots, source);
    }

    #[inline(always)]
    fn answer<S: request::Source<'a>>(slots: &mut Self::Slots, at: usize, source: &mut S) {
        <T as Fields<'a>>::answer(slots, at, source);
    }

    #[inline(always)]
    fn is_full(slots: &Self::Slots) -> bool {
        <T as Fields<'a>>::is_full(slots)
    }
}

impl<'a, A: Fields<'a>, B: Fields<'a>> Fields<'a> for (A, B) {
    const NAMES: head::List = A::NAMES.join(B::NAMES);
    const COOKIES: head::List = A::COOKIES.join(B::COOKIES);
    const QUERY: head::List = A::QUERY.join(B::QUERY);
    const NUMBERS: bool = A::NUMBERS && B::NUMBERS;
    const LINES: bool = A::LINES || B::LINES;

    type Slots = (A::Slots, B::Slots);
    type Held = (A::Held, B::Held);

    #[inline(always)]
    fn file((one, rest): &mut Self::Slots, at: usize, text: request::Text<'a>) {
        match at.checked_sub(A::NAMES.len()) {
            None => A::file(one, at, text),
            Some(at) => B::file(rest, at, text),
        }
    }

    #[inline(always)]
    fn crumb<const BLANK: bool>(
        (one, rest): &mut Self::Slots,
        text: &'a [u8],
    ) -> ops::ControlFlow<()> {
        let one = A::crumb::<BLANK>(one, text);
        let rest = B::crumb::<BLANK>(rest, text);
        if one.is_break() { rest } else { one }
    }

    #[inline(always)]
    fn pairs<S: request::Source<'a>>((one, rest): &mut Self::Slots, source: &mut S) {
        A::pairs(one, source);
        B::pairs(rest, source);
    }

    #[inline(always)]
    fn answer<S: request::Source<'a>>((one, rest): &mut Self::Slots, at: usize, source: &mut S) {
        match at.checked_sub(A::QUERY.len()) {
            None => A::answer(one, at, source),
            Some(at) => B::answer(rest, at, source),
        }
    }

    #[inline(always)]
    fn is_full((one, rest): &Self::Slots) -> bool {
        A::is_full(one) && B::is_full(rest)
    }
}
