use o3::data::bytes::write;
use sark::reply;
use std::num;

mod gather;
mod head;
mod lane;
mod out;

pub(crate) use gather::Gather;
pub(crate) use head::Head;
pub(crate) use lane::Lane;
pub(crate) use out::Out;

const GZIP: &write::Fixed<32> = &reply::Wire::Two.line("accept-encoding", b"gzip");
/// `content-length`, its value in no table
const LENGTH: [u8; 2] = [15, 13];

/// HTTP/2: many requests at once on one connection; an origin that speaks no HTTP/2 is a fault
#[derive(Clone, Copy)]
pub enum H2 {}

impl crate::Wire for H2 {
    const ALPN: &'static [u8] = b"h2";
    const DEPTH: usize = sark_h2::STREAMS;
    const EACH: num::NonZeroU32 = num::NonZeroU32::MIN.saturating_add(1);
    const LEAN: bool = true;

    type Head = Head;
    type Out<'a> = Out<'a>;
    type Lane<'d, Q: crate::Request<Self>, H, I, T> = Lane<'d, Q, H, I, T>;

    fn write<'a>(
        query: &'a crate::Query<Self>,
        out: Out<'_>,
    ) -> Result<crate::Whole<'a>, crate::Wrong> {
        use sark::{Verb, pack::Length};
        let Out { mut block, base } = out;
        let verb = query.head.top.verb;
        block.front(verb, base, query.head.top.path());
        let body = query.body.as_ref();
        let size = body.map_or(0, |body| body.as_ref().len());
        let is_told = size != 0 || matches!(verb, Verb::Post | Verb::Put | Verb::Patch);
        let length = is_told.then(|| Length::Known(size as u64).text());
        let length = length.map(|text| (LENGTH, text));
        let gzip = query.gzip.then_some(GZIP);
        block.lines((query.head.lines.as_slice(), (gzip, length)));
        block.end(size == 0).map_err(|_full| crate::Wrong::Space)?;
        Ok(crate::Whole {
            verb,
            load: body.filter(|_body| size != 0),
            gzip: query.gzip,
        })
    }
}
