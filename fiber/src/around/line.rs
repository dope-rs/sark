use crate::around::ids;
use o3::{
    data::bytes::write,
    proof::{decimal, width},
};
use sark::{reply, request};
use std::{fmt, net, time};

/// a line of the log: who asked for what, what was said to it and how long that took
pub(super) struct Line<'a> {
    pub(super) id: ids::Id,
    pub(super) start: time::Instant,
    pub(super) verb: sark::Verb,
    pub(super) target: request::Target<'a>,
    pub(super) peer: Option<net::IpAddr>,
    pub(super) link: Option<&'a sark::Link>,
    pub(super) note: Option<reply::Note>,
    pub(super) is_done: bool,
}

impl Line<'_> {
    fn write(&self, text: &mut write::Spill<'_>) {
        let request::Target { path, query } = self.target;
        let query = (!query.is_empty()).then_some((b"?", query));
        text.run(((self.id, b" "), (self.verb.as_str(), b" ")));
        text.run((path, query));
        let begun = self.link.and_then(sark::Link::begun);
        let code = self.note.map(|note| note.status.code().get());
        let code = begun.map(|begun| begun as u16).or(code);
        let size = self.note.and_then(|note| note.size);
        let size = size.filter(|_size| begun.is_none());
        text.run(((b" ", known(code)), (b" ", known(size))));
        let time = self.start.elapsed();
        let micros = time.subsec_micros() as usize;
        let places = [micros / 10_000, micros / 100 % 100, micros % 100];
        let places = places.map(|pair| decimal::Printer::<u8>::PAIRS[pair]);
        let whole = decimal::Printer::new(time.as_secs());
        text.run(((b" ", whole), ((b".", places), b" ")));
        match self.peer {
            Some(net::IpAddr::V4(peer)) => {
                let [a, b, c, d] = peer.octets().map(decimal::Printer::new);
                text.run((((a, b"."), (b, b".")), ((c, b"."), d)));
            }
            Some(net::IpAddr::V6(peer)) => text.run(peer.to_string()),
            None => text.run(b"-"),
        }
        text.run((!self.is_done).then_some(b" cancelled"));
    }
}

/// a number, or a dash where nobody knows it
fn known<T: width::Bitwidth>(
    number: Option<T>,
) -> (Option<decimal::Printer<T>>, Option<&'static [u8; 1]>) {
    let dash = number.is_none().then_some(b"-");
    (number.map(decimal::Printer::new), dash)
}

impl fmt::Display for Line<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut place = [0; 256];
        let mut text = write::Spill::new(&mut place);
        self.write(&mut text);
        let bytes = text.live();
        match str::from_utf8(bytes) {
            Ok(text) => f.write_str(text),
            Err(_) => f.write_str(&String::from_utf8_lossy(bytes)),
        }
    }
}
