use crate::run;
use dope::limit;
use dope_manifold::{conn, io};
use std::marker;

pub(super) const ROWS: u32 = 1 << 17;

/// what the lists of its worker keep of a connection
const REST: usize = 512;
/// the letters of a request that a page keeps, and as much for its values: more than that is lent
const BESIDE: usize = 2 << 10;
/// the first lines of a head that a peer has kept over HTTP/2: more than that is lent
const TABLE: usize = 1 << 10;
/// what a handshake keeps whose peer says nothing more
const HELLO: usize = 8 << 10;

/// a TCP connection of `S`, come in by one of `N` doors
pub struct Site<S, const N: usize>(marker::PhantomData<fn(S)>);

type Two<S> = sark_h2::Server<S, run::Limits<S>>;
type Work<'d, P> = <P as io::Protocol<'d>>::Work;

impl<S: run::Server, const N: usize> Site<S, N> {
    /// what a connection takes of ours however little its peer sends: a page that waits has its place in it
    pub(super) const fn need(has_tls: bool) -> limit::Need {
        use crate::host::Stream;
        use dope_manifold::conn::Rooms;
        let own = size_of::<Work<'_, run::Http<S>>>();
        let two = size_of::<Two<S>>() + size_of::<Work<'_, Two<S>>>() + TABLE;
        let page = size_of::<Stream<'_, S>>();
        let hello = if has_tls { HELLO } else { 0 };
        Rooms::need::<Self>((REST + own + two + page + BESIDE + hello) as u32)
    }
}

impl<'d, S: run::Server, const N: usize> conn::Kind<'d> for Site<S, N> {
    type Protocol = dope_tls::Wire<'d, dope_tls::Server<'d>, run::Http<S>>;
    type Intake = conn::Pick<ROWS, 256>;
    type Pace = run::Limits<S>;
    type Door = conn::Listen<'d, (), N>;

    const BESIDE: bool = false;
}
