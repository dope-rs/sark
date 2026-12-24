use sark::{reply, request};
use std::{fmt, net, time};

/// a line of the log: who asked for what, what was said to it and how long that took
pub(super) struct Line<'a> {
    pub(super) id: u64,
    pub(super) start: time::Instant,
    pub(super) verb: sark::Verb,
    pub(super) target: request::Target<'a>,
    pub(super) peer: Option<net::IpAddr>,
    pub(super) link: Option<&'a sark::Link>,
    pub(super) note: Option<reply::Note>,
    pub(super) is_done: bool,
}

impl fmt::Display for Line<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let request::Target { path, query } = self.target;
        let path = String::from_utf8_lossy(path);
        write!(f, "{:016x} {} {path}", self.id, self.verb.as_str())?;
        if !query.is_empty() {
            write!(f, "?{}", String::from_utf8_lossy(query))?;
        }
        let begun = self.link.and_then(sark::Link::begun);
        let code = self.note.map(|note| note.status.code().get());
        match begun.map(|begun| begun as u16).or(code) {
            Some(code) => write!(f, " {code} ")?,
            None => f.write_str(" - ")?,
        }
        match self.note.and_then(|note| note.size) {
            Some(size) if begun.is_none() => size.fmt(f)?,
            _ => f.write_str("-")?,
        }
        let time = self.start.elapsed();
        write!(f, " {}.{:06} ", time.as_secs(), time.subsec_micros())?;
        match self.peer {
            Some(peer) => peer.fmt(f)?,
            None => f.write_str("-")?,
        }
        f.write_str(if self.is_done { "" } else { " cancelled" })
    }
}
