use o3::data::bytes::write;
use sark::reply;
use std::cell;

/// how an answer is spelled on HTTP/1.1
pub(crate) struct Plan<'a> {
    clock: &'a sark::Clock,
    said: crate::Said,
    /// the body that its page may send back as it came
    pub(crate) echo: Option<&'a crate::Echo<'a>>,
    /// what says that an answer in pieces has begun
    pub(crate) link: Option<&'a sark::Link>,
    /// what its head has kept for a length that nobody knew yet
    places: cell::Cell<Option<reply::Places>>,
}

const OK: &write::Fixed<32> = &write::Fixed::new(reply::Media::ONE);
const CLOSE: &write::Fixed<32> = &write::Fixed::new(b"connection: close\r\n");
const KEEP: &write::Fixed<32> = &write::Fixed::new(b"connection: keep-alive\r\n");
const CHUNKS: &write::Fixed<32> = &write::Fixed::new(b"transfer-encoding: chunked\r\n");
const END: &str = "\r\n";
/// a head that ends with the length of its body
const ENDS: &str = "\r\n\r\n";

impl<'a> Plan<'a> {
    pub(crate) const fn new(clock: &'a sark::Clock, said: crate::Said) -> Self {
        Self {
            clock,
            said,
            echo: None,
            link: None,
            places: cell::Cell::new(None),
        }
    }

    /// all up to the length of a body, and that with its `end`
    #[inline(always)]
    fn head(&self, lead: reply::Lead, end: &'static str) -> impl write::Phrase + use<'a> {
        use o3::proof::decimal::Printer;
        use sark::Status;
        let status = lead.status;
        let (ok, other) = if status == Status::OK {
            (Some(OK), None)
        } else {
            let line = (status.digits(), (" ", (status.reason(), "\r\ndate: ")));
            (None, Some(("HTTP/1.1 ", line)))
        };
        let (known, later) = match lead.size {
            reply::Size::Known(size) => (Some((Printer::new(size), end)), None),
            reply::Size::Later(guess) => {
                let places = reply::Places::of(guess);
                self.places.set(Some(places));
                (None, Some((places.blank(), end)))
            }
            reply::Size::Open | reply::Size::None => (None, None),
        };
        let kind = (lead.one(), (known, later));
        ((ok, other), (self.clock.date().as_bytes(), kind))
    }

    /// what this head has kept; an error's page is laid with the pen of the one that broke off
    #[inline(always)]
    fn kept(&self, lead: reply::Lead) -> Option<reply::Places> {
        match lead.size {
            reply::Size::Later(_) => self.places.get(),
            _ => None,
        }
    }
}

impl<'a> reply::Plan for Plan<'a> {
    const WIRE: reply::Wire = reply::Wire::One;
    const EXACT: bool = true;

    #[inline(always)]
    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<'a> {
        self.head(lead, END)
    }

    #[inline(always)]
    fn gap(&self, place: reply::Place, _: u64) -> impl write::Phrase + use<'a> {
        let is_old = self.said.contains(crate::Said::OLD);
        let is_last = self.said.contains(crate::Said::LAST);
        let chunks = (place == reply::Place::Open && !is_old).then_some(CHUNKS);
        let link = match (is_last, is_old) {
            (true, _) => Some(CLOSE),
            (false, true) => Some(KEEP),
            (false, false) => None,
        };
        let alt = self.clock.alt;
        let alt = alt.filter(|_line| self.said.contains(crate::Said::ALT));
        (chunks, ((link, alt.map(|line| line.on(Self::WIRE))), END))
    }

    fn echo(&self, bytes: &[u8]) -> Option<u64> {
        self.echo?.take(bytes)
    }

    #[inline(always)]
    fn usual<'s>(
        &self,
        lead: reply::Lead,
        line: Option<&'static reply::Line>,
        _: &'s mut [reply::Few; 3],
    ) -> Option<(
        impl write::Phrase + use<'a, 's>,
        impl write::Phrase + use<'a, 's>,
    )> {
        line.is_none().then_some((self.head(lead, ENDS), ""))
    }

    #[inline(always)]
    fn close(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, at: usize) -> usize {
        let Some(places) = self.kept(lead) else {
            return at;
        };
        let size = sheet.size() - at;
        places.fill(sheet, at - ENDS.len(), size) + ENDS.len()
    }

    #[inline(always)]
    fn whole(&self, whole: &'static reply::Whole) -> Option<impl write::Phrase + use<'a>> {
        let text = whole.one()?;
        Some((OK, (self.clock.date().as_bytes(), text)))
    }

    #[inline(always)]
    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        if let Some(places) = self.kept(lead) {
            places.fill(sheet, seal.front - END.len(), seal.size);
        }
    }

    #[inline(always)]
    fn is_open(&self) -> bool {
        self.link.is_some_and(|link| link.begun().is_some())
    }

    #[inline(always)]
    fn is_plain(&self) -> bool {
        const ODD: crate::Said = crate::Said::LAST
            .with(crate::Said::OLD)
            .with(crate::Said::ALT);
        !self.said.contains(ODD)
    }

    #[inline(always)]
    fn plain(self) -> Self {
        Self {
            said: crate::Said::NONE,
            ..self
        }
    }
}
