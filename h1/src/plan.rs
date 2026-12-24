use o3::data::bytes::write;
use sark::{head, reply};

/// how an answer is spelled on HTTP/1.1
pub(crate) struct Plan<'a> {
    date: &'a sark::Date,
    said: crate::Said,
    /// the body that its page may send back as it came
    pub(crate) echo: Option<&'a crate::Echo<'a>>,
    /// what says that an answer in pieces has begun
    pub(crate) link: Option<&'a sark::Link>,
}

impl<'a> Plan<'a> {
    pub(crate) const fn new(date: &'a sark::Date, said: crate::Said) -> Self {
        Self {
            date,
            said,
            echo: None,
            link: None,
        }
    }
}

const OK: &write::Fixed<32> = &write::Fixed::new(reply::Media::ONE);
const CLOSE: &write::Fixed<32> = &write::Fixed::new(b"connection: close\r\n");
const KEEP: &write::Fixed<32> = &write::Fixed::new(b"connection: keep-alive\r\n");
const CHUNKS: &write::Fixed<32> = &write::Fixed::new(b"transfer-encoding: chunked\r\n");
const LENGTH: &write::Fixed<16> = &write::Fixed::new(b"content-length: ");
const END: &write::Fixed<16> = &write::Fixed::new(b"\r\n");

impl<'a> reply::Plan for Plan<'a> {
    const WIRE: reply::Wire = reply::Wire::One;

    #[inline(always)]
    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<'a> {
        use o3::proof::decimal::Printer;
        use sark::Status;
        let status = lead.status;
        let (ok, other) = if status == Status::OK {
            (Some(OK), None)
        } else {
            let line = (status.digits(), (" ", (status.reason(), "\r\ndate: ")));
            (None, Some(("HTTP/1.1 ", line)))
        };
        let kind = lead.kind(Self::WIRE);
        let known = match lead.size {
            reply::Size::Known(size) => Some((LENGTH, (Printer::new(size), END))),
            _ => None,
        };
        ((ok, other), (self.date.as_bytes(), (kind, known)))
    }

    #[inline(always)]
    fn gap(&self, place: reply::Place) -> impl write::Phrase + use<'a> {
        let is_old = self.said.contains(crate::Said::OLD);
        let is_last = self.said.contains(crate::Said::LAST);
        let chunks = (place == reply::Place::Open && !is_old).then_some(CHUNKS);
        let close = is_last.then_some(CLOSE);
        let keep = (is_old && !is_last).then_some(KEEP);
        (chunks, ((close, keep), END))
    }

    fn echo(&self, bytes: &[u8]) -> Option<u64> {
        self.echo?.take(bytes)
    }

    fn usual(
        &self,
        (media, coding): (&'static reply::Media, Option<head::Coding>),
        line: Option<&'static reply::Line>,
    ) -> Option<(impl write::Phrase + use<'a>, impl write::Phrase + use<'a>)> {
        line.is_none().then_some((media.one(coding), ""))
    }

    #[inline(always)]
    fn close(&self, sheet: &mut reply::Sheet<'_>, at: usize) -> usize {
        let size = sheet.size() - at;
        let date = sheet.text().get_mut(reply::Media::ONE.len()..);
        if let Some(date) = date.and_then(<[u8]>::first_chunk_mut) {
            *date = *self.date.as_bytes();
        }
        at + sheet.number::<b' '>(at - b"\r\n\r\n".len(), size)
    }

    #[inline(always)]
    fn whole(&self, whole: &'static reply::Whole) -> Option<impl write::Phrase + use<'a>> {
        let text = whole.one()?;
        Some((OK, (self.date.as_bytes(), text)))
    }

    #[inline(always)]
    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        if lead.size == reply::Size::Later {
            sheet.number::<b' '>(seal.front - b"\r\n".len(), seal.size);
        }
    }

    #[inline(always)]
    fn is_open(&self) -> bool {
        self.link.is_some_and(|link| link.begun().is_some())
    }

    #[inline(always)]
    fn is_plain(&self) -> bool {
        !self.said.contains(crate::Said::LAST.with(crate::Said::OLD))
    }

    #[inline(always)]
    fn plain(self) -> Self {
        Self {
            said: crate::Said::NONE,
            ..self
        }
    }
}
