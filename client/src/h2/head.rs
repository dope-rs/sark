use o3::data::bytes::write;
use sark::reply;

const JSON: &write::Fixed<64> = &reply::Wire::Two.line("content-type", reply::JSON.name.as_bytes());

/// the target of a request, and its fields in the code of HTTP/2
#[derive(Clone)]
pub struct Head {
    pub(super) top: crate::Head,
    pub(super) lines: Vec<u8>,
}

impl crate::Spell for Head {
    fn new(verb: sark::Verb, path: &str) -> Result<Self, crate::Wrong> {
        Ok(Self {
            top: crate::Head::new(verb, path)?,
            lines: Vec::new(),
        })
    }

    fn verb(&self) -> sark::Verb {
        self.top.verb
    }

    fn json(&mut self) {
        self.lines.extend_from_slice(JSON.as_bytes());
    }

    /// no table keeps a field of a request; one that is `Secret` says so to every peer behind the first
    fn header<V: reply::Value>(&mut self, name: &str, value: V) -> Result<(), crate::Wrong> {
        use crate::Field;
        use sark::{
            pack::Integer,
            reply::{Lines, Sheet},
        };
        use std::mem::take;
        if value.is_absent() {
            return Ok(());
        }
        let name = Field::judge(name)?;
        let mut sheet = Sheet::from(take(&mut self.lines));
        let first = if V::SECRET {
            reply::Wire::Two.never(0)
        } else {
            0
        };
        let (size, count) = Integer::spell(7, 0, name.len() as u64);
        sheet.run(([first], &size[..count]));
        let at = sheet.size();
        sheet.run(name);
        sheet.text()[at..].make_ascii_lowercase();
        Lines::new(reply::Wire::Two, &mut sheet).value(&value);
        self.lines = sheet.into();
        Ok(())
    }
}
