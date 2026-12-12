use sark_http::payload::response::dispatch::route::{Mode, Policy};

const VARY: &[u8] = b"vary: Accept-Encoding\r\n";
pub(in crate::wire) const DATE: &[u8] = b"Date: ";
pub(in crate::wire) const CRLF: &[u8] = b"\r\n";
pub(super) const KEEP_ALIVE: &[u8] = b"Connection: keep-alive\r\n";
pub(super) const CLOSE: &[u8] = b"Connection: close\r\n";
pub(super) const CHUNKED: &[u8] = b"Transfer-Encoding: chunked\r\n";

pub(super) const fn vary(policy: &Policy) -> &[u8] {
    match policy.mode {
        Mode::Plain => &[],
        Mode::Gzip | Mode::RequiredGzip => VARY,
    }
}

const PREFIX: usize = VARY.len() + DATE.len();

pub(super) const fn tail_prefix(policy: &Policy, dated: bool) -> ([u8; PREFIX], usize) {
    let pieces = [vary(policy), if dated { DATE } else { &[] }];
    let mut bytes = [0; PREFIX];
    let mut used = 0;
    let mut index = 0;
    while index < pieces.len() {
        let piece = pieces[index];
        let (_, spare) = bytes.split_at_mut(used);
        let (field, _) = spare.split_at_mut(piece.len());
        field.copy_from_slice(piece);
        used += piece.len();
        index += 1;
    }
    (bytes, used)
}
