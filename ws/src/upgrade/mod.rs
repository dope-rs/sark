use sark::{head, request};

mod accept;
mod key;

pub use accept::Accept;
pub use key::Key;

/// whether an `upgrade` names what we speak
pub(crate) fn is_ours(word: Option<&[u8]>) -> bool {
    word.is_some_and(|word| word.eq_ignore_ascii_case(b"websocket"))
}

#[derive(Default)]
pub struct Upgrade<'a> {
    key: Option<&'a [u8]>,
    version: Option<&'a [u8]>,
    names: String,
    is_bad: bool,
}

impl<'a> head::Fields<'a> for Upgrade<'a> {
    const NAMES: head::List = head::List::of(&[
        "sec-websocket-key",
        "sec-websocket-version",
        "sec-websocket-protocol",
        "transfer-encoding",
    ]);

    type Slots = Self;
    type Held = head::Reads;

    fn file(ask: &mut Self, at: usize, text: request::Text<'a>) {
        let value = text.raw();
        match at {
            0 => ask.is_bad |= ask.key.replace(value).is_some(),
            1 => ask.is_bad |= ask.version.replace(value).is_some(),
            2 => ask.offer(value),
            _ => ask.is_bad = true,
        }
    }
}

impl Upgrade<'_> {
    fn offer(&mut self, value: &[u8]) {
        for item in value.split(|byte| *byte == b',') {
            use o3::data::bytes::scan::Ascii;
            use sark::head::Name;
            let name = Ascii::<{ Name::TOKEN }>::parse(item.trim_ascii());
            let name = name.map_or("", |word| word.as_str());
            if name.is_empty() {
                self.is_bad = true;
                return;
            }
            if !self.names.is_empty() {
                self.names.push(',');
            }
            self.names.push_str(name);
        }
    }

    pub fn read(self, head: &head::Head<'_>) -> Result<(Key, String), sark::Refusal> {
        use sark::Verb;
        if !is_ours(head.body.upgrade) {
            return Err(sark::Refusal::Upgrade);
        }
        if self.is_bad || head.verb != Verb::Get || head.body.length.is_some_and(|size| size != 0) {
            return Err(sark::Refusal::Bad);
        }
        if self.version != Some(b"13") {
            return Err(sark::Refusal::Upgrade);
        }
        let key = self.key.and_then(Key::read).ok_or(sark::Refusal::Bad)?;
        Ok((key, self.names))
    }
}
