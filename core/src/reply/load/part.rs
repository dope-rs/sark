use std::{ops, rc};

/// a part of a text that others hold too
#[derive(Clone)]
pub struct Part {
    text: rc::Rc<Vec<u8>>,
    from: u32,
    to: u32,
}

impl Part {
    pub(crate) fn new(text: rc::Rc<Vec<u8>>, place: ops::Range<u64>) -> Option<Self> {
        let from = place.start.try_into().ok()?;
        let to = place.end.try_into().ok()?;
        let part = Self { text, from, to };
        part.get().is_some().then_some(part)
    }

    fn get(&self) -> Option<&[u8]> {
        self.text.get(self.from as usize..self.to as usize)
    }
}

impl AsRef<[u8]> for Part {
    fn as_ref(&self) -> &[u8] {
        self.get().unwrap_or_default()
    }
}
