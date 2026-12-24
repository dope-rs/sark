use dope_manifold::io;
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
            reply::Size::Later(guess) => Some(reply::Places::of(guess).blank()),
            _ => None,
        };
        let coding = lead.coding.map(Coding::name);
        (
            (lead.status.digits(), ("|", (lead.media.name, "|"))),
            ((coding, "|"), ((known, later), "|")),
        )
    }

    fn gap(&self, place: reply::Place, _: u64) -> impl write::Phrase + use<> {
        ("|", (place == reply::Place::Near).then_some(""))
    }

    fn usual<'s>(
        &self,
        lead: reply::Lead,
        line: Option<&'static reply::Line>,
        _: &'s mut [reply::Few; 3],
    ) -> Option<(impl write::Phrase + use<'s>, impl write::Phrase + use<'s>)> {
        line.is_none().then_some(((self.front(lead), "|"), ""))
    }

    fn close(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, at: usize) -> usize {
        match lead.size {
            reply::Size::Later(guess) => {
                let size = sheet.size() - at;
                reply::Places::of(guess).fill(sheet, at - 2, size) + 2
            }
            _ => at,
        }
    }

    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        if let reply::Size::Later(guess) = lead.size {
            reply::Places::of(guess).fill(sheet, seal.front - 1, seal.size);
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

    /// a turn of a worker that lends whatever is asked
    pub fn seen() -> &'static io::Seen<'static, 'static> {
        SEEN.with(|seen| *seen)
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

    /// the text of a file, on a shelf of its own
    pub fn form(text: &[u8]) -> files::Form {
        use sark::reply::Store;
        Store::new(text.len()).shelve(text.to_vec()).into()
    }

    /// a file, as its answer is written for this head
    pub fn asset(file: &rc::Rc<files::Asset>, head: &head::Head<'_>) -> reply::Owed {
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
        seen: Desk::seen(),
    }
}

thread_local! {
    static SEEN: &'static io::Seen<'static, 'static> = {
        use dope_test::{Clock, Turn};
        let turn: &Turn = Box::leak(Turn::new().into());
        let pass: &io::Pass<'_> = Box::leak(turn.pass(Clock::tick(0)).into());
        Box::leak(io::Seen::from(pass).into())
    };
}
