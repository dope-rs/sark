use crate::{head, request};

#[derive(Clone, Copy, Debug)]
pub struct Lines<'a>(pub(super) &'a [u8]);

impl<'a> Lines<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &'a [u8] {
        self.0
    }

    pub const fn len(self) -> usize {
        self.0.len()
    }

    pub const fn is_empty(self) -> bool {
        self.0.is_empty()
    }

    /// the lines in front of the empty one that ends them, `rest` stands behind it
    pub fn until(self, rest: &[u8]) -> Self {
        let end = self.0.len().saturating_sub(b"\r\n".len() + rest.len());
        Self(self.0.split_at(end).0)
    }

    pub(super) fn fill<F: head::Fields<'a>>(self, slots: &mut F::Slots) {
        if F::NAMES.is_empty() && F::COOKIES.is_empty() {
            return;
        }
        for (name, value) in self {
            F::line(slots, name.raw(), value.raw());
        }
    }

    pub fn find(self, name: head::Name) -> Result<Option<request::Text<'a>>, request::Invalid> {
        let mut found = None;
        for (key, value) in self {
            if key.is_named(name.as_str()) && found.replace(value).is_some() {
                return Err(request::Invalid::Twice);
            }
        }
        Ok(found)
    }
}

impl<'a> head::Fields<'a> for Lines<'a> {
    const LINES: bool = true;

    type Slots = ();
    type Held = head::Reads;
}

impl<'a> Iterator for Lines<'a> {
    type Item = (request::Text<'a>, request::Text<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        use crate::request::Code;
        use o3::data::bytes::scan::Hit;
        let (name, _, rest) = Hit::find(self.0, b":").ok()?.parts();
        let (value, rest) = match Hit::find(rest, b"\n") {
            Ok(end) => end.split(),
            Err(_open) => rest.split_at(rest.len()),
        };
        self.0 = rest;
        Some((
            request::Text::new(name, Code::Line),
            request::Text::new(value.trim_ascii(), Code::Line),
        ))
    }
}
