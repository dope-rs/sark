use sark_core::http::field::metadata::map::record::Entry;

pub const REQUEST: [Entry<'static>; 4] = [
    Entry::new(b":method", b"GET"),
    Entry::new(b":scheme", b"http"),
    Entry::new(b":path", b"/"),
    Entry::new(b"x-warming-sync", b"retained"),
];

pub const FIELDS: [Entry<'static>; 1] = [Entry::new(b"x-discard-sync", b"retained")];
