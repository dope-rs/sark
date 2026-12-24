use crate::run;
use dope::limit;
use dope_manifold::{
    conn,
    io::{self, layer},
};
use std::marker;

pub(super) const ROWS: u32 = 1 << 17;

/// what the lists of its worker keep of a connection
const REST: usize = 512;
/// the letters of a request that a page keeps, and as much for its values: more than that is lent
const BESIDE: usize = 2 << 10;
/// the first lines of a head that a peer has kept over HTTP/2: more than that is lent
const TABLE: usize = 1 << 10;

/// a TCP connection of `S`, come in by one of `N` doors
pub struct Site<S, const N: usize>(marker::PhantomData<fn(S)>);

type Two<S> = sark_h2::Server<S, run::Limits<S>>;
type Work<'d, P> = <P as io::Protocol<'d>>::Work;

impl<S: run::Server, const N: usize> Site<S, N> {
    /// what a connection keeps of ours from its accept on, by the door it came in by: a page that waits has its place in it
    pub(super) const fn rest(has_tls: bool) -> u32 {
        use crate::host::Stream;
        let own = size_of::<Work<'_, run::Http<S>>>();
        let two = size_of::<Two<S>>() + size_of::<Work<'_, Two<S>>>() + TABLE;
        let page = size_of::<Stream<'_, S>>();
        let tls = if has_tls {
            <S::Tls as layer::Server>::REST
        } else {
            0
        };
        (REST + own + two + page) as u32 + tls
    }

    /// `[all, any]`: whether all doors speak TLS, and whether one does
    pub(super) const fn need([all, any]: [bool; 2]) -> limit::Need {
        use dope_manifold::conn::Rooms;
        let hello = if any {
            <S::Tls as layer::Server>::HELLO - <S::Tls as layer::Server>::REST
        } else {
            0
        };
        Rooms::need::<Self>([Self::rest(all), Self::rest(any)], BESIDE as u32 + hello)
    }
}

impl<'d, S: run::Server, const N: usize> conn::Kind<'d> for Site<S, N> {
    type Protocol = <S::Tls as layer::Server>::Wire<'d, run::Http<S>>;
    type Intake = conn::Pick<ROWS, 256>;
    type Pace = run::Limits<S>;
    type Door = conn::Listen<'d, (), N>;

    const BESIDE: bool = false;
}
