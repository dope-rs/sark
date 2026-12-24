use crate::{
    json::{
        self, derive,
        read::{flat, place},
    },
    request,
};
use std::borrow;

/// an object that is being read, member by member
pub struct Object<'r, 'a> {
    /// stands at the value of the member that was found
    pub value: &'r mut json::Reader<'a>,
    pub(in crate::json) is_open: bool,
    pub(in crate::json) last: Option<&'static str>,
    pub(in crate::json) is_first: bool,
}

impl<'a> Object<'_, 'a> {
    #[inline(always)]
    pub fn member(
        &mut self,
        names: &derive::Names,
    ) -> Result<Option<(usize, &mut json::Reader<'a>)>, json::Error> {
        loop {
            let more = self
                .value
                .place
                .more(&mut self.is_open, &mut self.is_first, b'}')
                .map_err(|error| error.behind(self.last))?;
            if !more {
                return Ok(None);
            }
            if let Some(at) = key(&mut self.value.place, names)? {
                self.last = names.name(at);
                return Ok(Some((at, self.value)));
            }
        }
    }

    /// the next member, whatever its name is
    pub(in crate::json) fn named(
        &mut self,
    ) -> Result<Option<(borrow::Cow<'a, str>, &mut json::Reader<'a>)>, json::Error> {
        if !self.more()? {
            return Ok(None);
        }
        if !self.value.place.is_at(b'"') {
            return self.value.place.lost(request::Invalid::Byte);
        }
        let name = self.value.string()?;
        self.value.place.step(b':')?;
        Ok(Some((name, self.value)))
    }

    #[inline(always)]
    pub fn more(&mut self) -> Result<bool, json::Error> {
        let place = &mut self.value.place;
        match place.more(&mut self.is_open, &mut self.is_first, b'}') {
            Ok(is_more) => {
                if is_more {
                    place.blanks();
                }
                Ok(is_more)
            }
            Err(error) => Err(error.behind(self.last)),
        }
    }

    /// the member that has just been read, named when what follows it is wrong
    #[inline(always)]
    pub const fn note(&mut self, name: &'static str) {
        self.last = Some(name);
    }

    #[inline(always)]
    pub fn find(&mut self, names: &derive::Names) -> Result<usize, json::Error> {
        use crate::json::read::look::byte;
        let place = &mut self.value.place;
        let (mut ahead, at) = (place.ahead, place.at);
        if byte(ahead.as_bytes(), at) != b'"' {
            return place.lost(request::Invalid::Byte);
        }
        let read = flat::run(&mut ahead, at + 1, names, place.room);
        place.ahead = ahead;
        match read {
            Ok((found, at)) => {
                place.at = at;
                let Some(field) = found else {
                    return Ok(usize::MAX);
                };
                self.last = names.name(field);
                Ok(field)
            }
            Err(bad) => Err(json::Error::new(bad)),
        }
    }

    #[inline(always)]
    pub fn is_next(&mut self, name: &'static str, key: &'static str) -> bool {
        use crate::json::derive::Steps;
        let is_here = Steps(self.value).is_near(key);
        if is_here {
            self.last = Some(name);
        }
        is_here
    }
}

#[inline(always)]
fn key(place: &mut place::Place<'_>, names: &derive::Names) -> Result<Option<usize>, json::Error> {
    if !place.is_at(b'"') {
        return place.lost(request::Invalid::Byte);
    }
    use crate::json::read::look::is_here;
    let from = place.at + 1;
    let end = from + place.ahead.cut(from).map_or(0, str::len);
    if is_here(place.text(), end, "\":")
        && let Some(at) = names.find(place.text(), from, end)
    {
        place.at = end + 2;
        return Ok(Some(at));
    }
    let mut ahead = place.ahead;
    let read = flat::run(&mut ahead, from, names, place.room);
    place.ahead = ahead;
    let (found, at) = read.map_err(json::Error::new)?;
    place.at = at;
    Ok(found)
}
