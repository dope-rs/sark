use std::num;

/// HTTP/1.1: one request at a time on a connection
#[derive(Clone, Copy)]
pub enum H1 {}

impl crate::Wire for H1 {
    const ALPN: &'static [u8] = b"http/1.1";
    const DEPTH: usize = 1;
    const EACH: num::NonZeroU32 = num::NonZeroU32::MIN.saturating_add(63);
    const LEAN: bool = false;

    type Head = crate::Head;
    type Out<'a> = crate::Out<'a>;
    type Lane<'d, Q: crate::Request, H, I, T> = crate::Lane<'d, Q, H, I, T>;

    fn write<'a>(
        query: &'a crate::Query,
        out: crate::Out<'_>,
    ) -> Result<crate::Whole<'a>, crate::Wrong> {
        let mut lines = out.start(&query.head);
        if query.gzip {
            lines = lines.gzip();
        }
        match &query.body {
            Some(body) => lines.load(body),
            None => lines.end(),
        }
    }
}
