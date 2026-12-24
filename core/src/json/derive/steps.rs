use crate::{
    json::{self, derive, read::look},
    request,
};
use std::borrow;

/// the straight way through a text: each question whose answer is yes has taken the step, whole
pub struct Steps<'r, 'a>(pub &'r mut json::Reader<'a>);

impl<'r, 'a> Steps<'r, 'a> {
    #[inline(always)]
    pub fn blanks(&mut self) {
        self.0.place.blanks();
    }

    #[inline(always)]
    pub fn letter(&self, at: usize) -> u8 {
        use crate::json::read::look::byte;
        let place = &self.0.place;
        byte(place.text(), place.at + at)
    }

    #[inline(always)]
    pub fn is_word(&mut self, word: &'static str) -> bool {
        let place = &mut self.0.place;
        let is_here = look::is_here(place.text(), place.at, word);
        if is_here {
            place.at += word.len();
        }
        is_here
    }

    #[inline(always)]
    pub fn is_first(&mut self, key: &'static str) -> bool {
        let is_here = self.0.place.room != 0 && self.is_next(key);
        self.0.place.room -= usize::from(is_here);
        is_here
    }

    #[inline(always)]
    pub fn is_next(&mut self, key: &'static str) -> bool {
        if self.is_near(key) {
            return true;
        }
        let place = &mut self.0.place;
        if matches!(place.rest(), [b',' | b'{', b'"', ..] | [b'}', ..]) {
            return false;
        }
        let at = look::key(place.text(), place.at, key);
        let is_here = at != 0;
        if is_here {
            place.at = at;
        }
        is_here
    }

    #[inline(always)]
    pub(in crate::json) fn is_near(&mut self, key: &'static str) -> bool {
        let place = &mut self.0.place;
        if look::is_here(place.text(), place.at, key) {
            place.at += key.len();
            return true;
        }
        let (sign, name) = key.split_at(1);
        match place.rest() {
            [byte, b' ', b'"', ..]
                if sign.as_bytes() == [*byte]
                    && look::is_here(place.text(), place.at + 2, name) =>
            {
                place.at += key.len() + 1;
                true
            }
            _ => false,
        }
    }

    #[inline(always)]
    pub fn ends(&mut self) -> bool {
        let place = &mut self.0.place;
        let is_end = place.is_at(b'}');
        if is_end {
            place.at += 1;
            place.room += 1;
        }
        is_end
    }

    #[inline]
    pub fn again(self, last: Option<&'static str>) -> Result<json::Object<'r, 'a>, json::Error> {
        if last.is_none() {
            return self.0.object();
        }
        Ok(json::Object {
            value: self.0,
            is_open: true,
            last,
            is_first: false,
        })
    }

    /// the word of this member, which stands somewhere ahead in the object
    pub fn told(
        self,
        last: Option<&'static str>,
        tag: &'static str,
    ) -> Result<borrow::Cow<'a, str>, json::Error> {
        let mut object = self.again(last)?;
        while let Some((name, value)) = object.named()? {
            if name == tag {
                return value.string().map_err(|error| error.of(tag));
            }
            value.skip()?;
        }
        Err(object.value.fail(request::Invalid::Missing).of(tag))
    }

    pub fn tag(self, names: &derive::Names) -> Result<(borrow::Cow<'a, str>, bool), json::Error> {
        let mut near = self.0.clone();
        let mut object = near.object()?;
        let mut is_first = true;
        while let Some((at, value)) = object.member(names)? {
            if at != 0 {
                value.skip()?;
                is_first = false;
                continue;
            }
            let tag = value.string()?;
            if is_first {
                *self.0 = near;
            }
            return Ok((tag, is_first));
        }
        Err(near.fail(request::Invalid::Missing))
    }
}
