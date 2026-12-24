use crate::{
    json::{self, derive},
    request,
};
use std::borrow;

/// a record that stands flat in another or behind the word of an arm; alone it is read by its own derive
pub trait Group<'a>: Sized {
    const COUNT: usize;
    const STRICT: bool = false;

    type Slots;

    /// slots that nothing has filled
    fn blank() -> Self::Slots;

    /// its members in their order; if `is_first` they open the object
    #[inline(always)]
    fn ask(_: &mut json::Reader<'a>, _: bool) -> Result<(Self::Slots, derive::Asked), json::Error> {
        let asked = derive::Asked {
            last: None,
            is_whole: true,
        };
        Ok((Self::blank(), asked))
    }

    /// settles what has to be known before members are found by their names
    fn open(
        _: &mut Self::Slots,
        _: &json::Reader<'a>,
        _: Option<&'static str>,
    ) -> Result<(), json::Error> {
        Ok(())
    }

    fn find(_: &Self::Slots, _: &str) -> Option<usize> {
        None
    }

    /// reads the member that `find` has named and says its name
    fn member(
        _: &mut Self::Slots,
        _: usize,
        from: &mut json::Reader<'a>,
    ) -> Result<&'static str, json::Error> {
        Err(from.fail(request::Invalid::Unknown))
    }

    fn take(slots: Self::Slots, from: &json::Reader<'a>) -> Result<Self, json::Error>;

    /// an object of these members
    #[inline(always)]
    fn record(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        let (slots, asked) = Self::ask(from, true)?;
        if asked.is_whole && asked.last.is_some() && derive::Steps(&mut *from).ends() {
            return Self::take(slots, from);
        }
        let mut apart = from.clone();
        let value = Self::rest(&mut apart, slots, asked.last, None);
        *from = apart;
        value
    }

    /// the members behind the word of an arm
    #[inline(always)]
    fn arm(from: &mut json::Reader<'a>, tag: derive::Tag) -> Result<Self, json::Error> {
        let (slots, asked) = Self::ask(from, false)?;
        if asked.is_whole && derive::Steps(&mut *from).ends() {
            return Self::take(slots, from);
        }
        let mut apart = from.clone();
        let last = asked.last.or(Some(tag.name));
        let value = Self::rest(&mut apart, slots, last, Some(tag));
        *from = apart;
        value
    }

    /// what is left of the object, member by member
    #[inline(never)]
    fn rest(
        outer: &mut json::Reader<'a>,
        mut slots: Self::Slots,
        last: Option<&'static str>,
        mut tag: Option<derive::Tag>,
    ) -> Result<Self, json::Error> {
        let mut near = outer.clone();
        Self::open(&mut slots, &near, last)?;
        let mut object = derive::Steps(&mut near).again(last)?;
        while let Some((name, value)) = object.named()? {
            if let Some(tag) = &mut tag
                && name == tag.name
            {
                if tag.is_seen {
                    return Err(value.fail(request::Invalid::Twice).of(tag.name));
                }
                value.validate().map_err(|error| error.of(tag.name))?;
                tag.is_seen = true;
                object.note(tag.name);
            } else if let Some(at) = Self::find(&slots, &name) {
                let name = Self::member(&mut slots, at, value)?;
                object.note(name);
            } else if Self::STRICT || tag.is_some_and(|tag| tag.is_strict) {
                return Err(value.fail(request::Invalid::Unknown));
            } else {
                value.skip()?;
            }
        }
        let value = Self::take(slots, &near)?;
        *outer = near;
        Ok(value)
    }
}

impl<'a> Group<'a> for derive::Word<'a> {
    const COUNT: usize = 0;

    type Slots = borrow::Cow<'a, str>;

    fn blank() -> Self::Slots {
        borrow::Cow::Borrowed("")
    }

    fn take(word: Self::Slots, _: &json::Reader<'a>) -> Result<Self, json::Error> {
        Ok(Self(word))
    }
}

impl<'a> Group<'a> for () {
    const COUNT: usize = 0;

    type Slots = ();

    fn blank() {}

    fn take((): (), _: &json::Reader<'a>) -> Result<Self, json::Error> {
        Ok(())
    }
}
