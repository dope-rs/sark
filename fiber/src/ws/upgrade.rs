use crate::ws;
use sark::{head, request};
use sark_ws::upgrade;
use std::{cell, pin, range, rc, task};

const DONE: &[u8] = &sark_ws::Close::NORMAL.frame(0);
const LOST: &[u8] = &sark_ws::Close::ERROR.frame(0);

/// a request that would become a WebSocket
pub struct Upgrade {
    link: rc::Rc<sark::Link>,
    key: upgrade::Key,
    names: String,
    choice: cell::Cell<range::Range<usize>>,
}

impl<'a> head::Fields<'a> for Upgrade {
    const NAMES: head::List = <upgrade::Upgrade<'a> as head::Fields<'a>>::NAMES;

    type Slots = upgrade::Upgrade<'a>;
    type Held = head::Reads;

    fn file(ask: &mut Self::Slots, at: usize, text: request::Text<'a>) {
        <upgrade::Upgrade<'a> as head::Fields<'a>>::file(ask, at, text);
    }
}

impl<'a> request::Argument<'a> for Upgrade {
    const FLOWS: bool = true;
    const WRITES: bool = true;
    const PIPES: bool = true;

    fn take(
        request: &request::Request<'a>,
        ask: upgrade::Upgrade<'a>,
    ) -> Result<Self, sark::Refusal> {
        let (key, names) = ask.read(request.head)?;
        Ok(Self {
            link: request.link.ok_or(sark::Refusal::Bad)?.clone(),
            key,
            names,
            choice: cell::Cell::default(),
        })
    }
}

impl Upgrade {
    pub fn protocols(&self) -> impl Iterator<Item = &str> {
        self.names.split(',').filter(|name| !name.is_empty())
    }

    pub fn protocol(&self, name: &str) -> sark::Result<&Self> {
        let mut names = self.protocols();
        let name = names.find(|item| *item == name);
        let choice = name.and_then(|name| self.names.substr_range(name));
        self.choice.set(choice.ok_or(sark::Status::BAD_REQUEST)?);
        Ok(self)
    }

    pub fn open(
        &self,
    ) -> impl dope_fiber::Op<Output = sark::Result<(ws::Sender<'_>, ws::Receiver<'_>)>> {
        Open(self)
    }
}

struct Open<'a>(&'a Upgrade);

impl<'a> dope_fiber::Op for Open<'a> {
    type Output = sark::Result<(ws::Sender<'a>, ws::Receiver<'a>)>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let link = &*self.0.link;
        if link.begun().is_some() {
            return task::Poll::Ready(Err(sark::Status::CONFLICT.into()));
        }
        let accept = self.0.key.accept();
        let accept = accept.ok_or(sark::Status::SERVICE_UNAVAILABLE)?;
        let name = self.0.names.get(self.0.choice.get());
        let name = name.filter(|name| !name.is_empty());
        use sark::reply::Sheet;
        let mut sheet = Sheet::from(turn.io.space.lend());
        sheet.run(accept.head(name, &link.switch()));
        if let Some(head) = sheet.finish() {
            link.hold(head.owe(turn.seen)?, turn.seen)?;
        }
        link.end(DONE, LOST);
        task::Poll::Ready(Ok((ws::Sender::new(link), ws::Receiver::new(link))))
    }
}
