use dope::timer;
use dope_manifold::{desk, io};

/// a request of one's own, written when a connection is free
pub trait Request<W: crate::Wire = crate::H1> {
    const WARM: bool = false;
    /// how long the peer may leave unread what is sent to it
    const SEND: timer::Span = <io::Public as io::Pace>::SEND;
    /// how long a peer that was lost is left alone before it is dialled again
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(250), timer::Span::ms(30_000));

    fn write(&self, out: W::Out<'_>) -> Result<crate::Whole<'_>, crate::Wrong>;

    fn limit(&self) -> u32;

    /// it is on its way, `is_used`: on a connection that has answered before
    fn sent(&self, _is_used: bool) {}
}
