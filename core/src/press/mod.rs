use crate::{head, reply};
use o3::data::bytes::write;

/// RFC 7932 over a text that comes in parts: what stood before is found by its part, not by its letters
pub(crate) mod brotli;
mod fault;
mod sealed;

pub use fault::Fault;

/// the text that it keeps for the next
const TEXT: usize = 1 << 20;

/// what makes the answers of a worker smaller, and reads a body that came in gzip
pub struct Press {
    gzip: sealed::Engine,
    brotli: Option<brotli::Coder>,
    pub(crate) text: Vec<u8>,
}

pub(crate) enum Packed<'p> {
    Brotli(&'p mut brotli::Coder, &'p [u8]),
    Gzip(&'p mut sealed::Engine, &'p [u8]),
    Stored(brotli::Stored<'p>),
}

impl Press {
    /// what it keeps of memory: a text, and its tables
    pub const ROOM: usize = 2 * TEXT;

    /// `None` when memory is short, or when gzip knows no such level: -1 to 12
    pub fn new(level: i32) -> Option<Self> {
        Some(Self {
            gzip: sealed::Engine::new(level)?,
            brotli: None,
            text: Vec::new(),
        })
    }

    /// the text of a body in gzip, if it has no more than `limit` bytes
    pub fn unpack(body: &[u8], limit: u32) -> Result<Vec<u8>, Fault> {
        use crate::press::sealed::Reader;
        const SHRINK: usize = 1032;
        let limit = limit as usize;
        let mut reader = Reader::new().ok_or(Fault::Memory)?;
        let mut text = Vec::new();
        let mut rest = body;
        while !rest.is_empty() {
            let size = rest.last_chunk::<4>().ok_or(Fault::Broken)?;
            let most = limit - text.len();
            let guess = u32::from_le_bytes(*size) as usize;
            let mut room = guess.clamp(64, SHRINK * rest.len()).min(most);
            let used = loop {
                text.reserve_exact(room);
                match reader.read(rest, room, &mut text)? {
                    Some(used) => break used,
                    None if room == most => return Err(Fault::Long),
                    None => room = (2 * room).min(most),
                }
            };
            rest = rest.get(used..).ok_or(Fault::Broken)?;
        }
        Ok(text)
    }

    pub(crate) fn brotli(&mut self) -> &mut brotli::Coder {
        self.brotli.get_or_insert_with(brotli::Coder::new)
    }

    pub(crate) fn text<'a>(&mut self) -> reply::Sheet<'a> {
        use std::mem::take;
        let mut text = take(&mut self.text);
        text.clear();
        text.shrink_to(TEXT);
        text.into()
    }

    pub(crate) fn pack<'p>(
        &'p mut self,
        text: &'p [u8],
        coding: head::Coding,
        accept: head::Accept,
    ) -> Option<(head::Coding, Packed<'p>)> {
        use crate::reply::Offer;
        if coding == head::Coding::Brotli && text.len() >= Offer::LEAST {
            let coder = self.brotli.get_or_insert_with(brotli::Coder::new);
            if coder.whole(&text).is_some() {
                return Some((coding, Packed::Brotli(coder, text)));
            }
        }
        if accept.weight(head::Coding::Gzip) != 0 {
            return Some((head::Coding::Gzip, Packed::Gzip(&mut self.gzip, text)));
        }
        if !accept.is_strict() {
            return None;
        }
        Some((head::Coding::Brotli, Packed::Stored(brotli::Stored(text))))
    }
}

impl reply::Body for Packed<'_> {
    const MEDIA: &'static reply::Media = &reply::BLANK;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        match self {
            Self::Brotli(coder, text) => brotli::Packed { coder, body: &text }.write(out, head),
            Self::Stored(text) => {
                text.write(out, head);
                Ok(())
            }
            Self::Gzip(engine, text) => {
                out.run(head);
                let most = engine.most(text.len());
                let mut apart = reply::Sheet::default();
                let is_apart = most > out.spare();
                let sheet = if is_apart { &mut apart } else { &mut *out };
                let start = sheet.size();
                let count = engine.gzip(text, sheet.room(most).unwrap_or_default());
                if count == 0 {
                    use crate::Status;
                    return Err(Status::INTERNAL_SERVER_ERROR.into());
                }
                sheet.cut(start + count);
                if is_apart {
                    out.run(&*apart.text());
                }
                Ok(())
            }
        }
    }

    /// a text is mostly packed to a third, or a fourth
    fn guess(&self) -> usize {
        match self {
            Self::Brotli(_, text) | Self::Gzip(_, text) => text.len() / 4,
            Self::Stored(text) => text.0.len(),
        }
    }
}
