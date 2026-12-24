use crate::ask;
use sark::reply;

/// the target and the fields of a request, for any peer
#[derive(Clone, Debug)]
pub struct Head {
    pub verb: sark::Verb,
    path: usize,
    text: Vec<u8>,
}

impl Head {
    pub fn new(verb: sark::Verb, path: &str) -> Result<Self, ask::Wrong> {
        Ok(Self {
            verb,
            path: judged(verb, path)?.len(),
            text: path.into(),
        })
    }

    pub fn path(&self) -> &[u8] {
        self.parts().0
    }

    pub fn field(&mut self, field: &'static ask::Field) {
        self.text.extend_from_slice(field.0.as_bytes());
    }

    pub fn header(&mut self, name: &str, value: impl reply::Value) -> Result<(), ask::Wrong> {
        use crate::ask::field::line;
        use sark::reply::Sheet;
        use std::mem::take;
        let mut sheet = Sheet::from(take(&mut self.text));
        let result = line(&mut sheet, name, value);
        self.text = sheet.into();
        result
    }

    pub(super) fn parts(&self) -> (&[u8], &[u8]) {
        self.text.split_at(self.path)
    }
}

pub(super) fn judged(verb: sark::Verb, path: &str) -> Result<&[u8], ask::Wrong> {
    use sark::request::Target;
    let path = path.as_bytes();
    if verb == sark::Verb::Connect || Target::parse(path).is_none() {
        return Err(ask::Wrong::Path);
    }
    Ok(path)
}
