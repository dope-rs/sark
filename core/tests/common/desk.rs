use o3::data::bytes::write;
use sark::{files, head, press, reply};
use std::rc;

#[derive(Clone, Copy)]
pub struct Wire;

impl reply::Plan for Wire {
    const WIRE: reply::Wire = reply::Wire::One;
    const EXACT: bool = true;

    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<> {
        use o3::proof::decimal::Printer;
        use sark::head::Coding;
        let known = match lead.size {
            reply::Size::Known(size) => Some(Printer::new(size)),
            _ => None,
        };
        let later = match lead.size {
            reply::Size::Later(places) => Some(places.blank()),
            _ => None,
        };
        let coding = lead.coding.map(Coding::name);
        (
            (lead.status.digits(), ("|", (lead.media.name, "|"))),
            ((coding, "|"), ((known, later), "|")),
        )
    }

    fn gap(&self, place: reply::Place) -> impl write::Phrase + use<> {
        ("|", (place == reply::Place::Near).then_some(""))
    }

    fn usual(
        &self,
        lead: reply::Lead,
        line: Option<&'static reply::Line>,
    ) -> Option<(impl write::Phrase + use<>, impl write::Phrase + use<>)> {
        line.is_none().then_some(((self.front(lead), "|"), ""))
    }

    fn close(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, at: usize) -> usize {
        match lead.size {
            reply::Size::Later(places) => {
                let size = sheet.size() - at;
                places.fill(sheet, at - 2, size) + 2
            }
            _ => at,
        }
    }

    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        if let reply::Size::Later(places) = lead.size {
            places.fill(sheet, seal.front - 1, seal.size);
        }
    }

    fn trail(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        use sark::reply::Lines;
        sheet.run("|");
        trailers.write(&mut Lines::new(reply::Wire::One, sheet));
    }
}

pub struct Desk {
    press: press::Press,
    pub window: Vec<u8>,
}

impl Desk {
    pub fn new(size: usize) -> Self {
        Self {
            press: press::Press::new(1).expect("press"),
            window: vec![0; size],
        }
    }

    pub fn out(
        &mut self,
        offer: reply::Offer,
    ) -> reply::Out<'_, reply::Way<'_, Wire, reply::Sheet<'_>>> {
        reply::Out::new(pen(offer, Some(&mut self.press)), reply::Sheet::default())
    }

    pub fn send<M>(&mut self, offer: reply::Offer, answer: impl reply::Response<M>) -> Vec<u8> {
        use dope::queue::Space;
        let pen = pen(offer, Some(&mut self.press));
        let mut end = 0;
        let space = Space::new(&mut self.window, &mut end);
        let sent = answer.send(reply::Out::new(pen, space));
        let mut text = self.window[..end as usize].to_vec();
        if let Some(rest) = reply::More::from(sent).text {
            text.extend_from_slice(rest.as_ref());
        }
        text
    }

    /// who takes an answer in these codings
    pub fn takes(codings: &[u8]) -> reply::Offer {
        use sark::head::Accept;
        reply::Offer {
            packs: true,
            accept: Accept::ANY.with(codings),
            is_silent: false,
        }
    }

    /// a file, as its answer is written for this head
    pub fn asset(file: &rc::Rc<files::Asset>, head: &head::Head<'_>) -> reply::Load {
        let sent = file.clone().send(Self::on(head));
        reply::More::from(sent).text.expect("asset response")
    }

    /// where an answer to this head is written
    pub fn on<'a>(
        head: &'a head::Head<'a>,
    ) -> reply::Out<'a, reply::Way<'a, Wire, reply::Sheet<'a>>> {
        use sark::Verb;
        let offer = reply::Offer {
            accept: head.accept,
            is_silent: head.verb == Verb::Head,
            packs: false,
        };
        let mut pen = pen(offer, None);
        pen.terms = head.terms();
        reply::Out::new(pen, reply::Sheet::default())
    }
}

fn pen(offer: reply::Offer, press: Option<&mut press::Press>) -> reply::Pen<'_, Wire> {
    reply::Pen {
        terms: None,
        press,
        carrier: Wire,
        offer,
    }
}
