use crate::run;
use dope_manifold::conn;
use std::marker;

pub(super) const ROWS: u32 = 1 << 17;

/// a TCP connection of `S`, come in by one of `N` doors
pub struct Site<S, const N: usize>(marker::PhantomData<fn(S)>);

impl<'d, S: run::Server, const N: usize> conn::Kind<'d> for Site<S, N> {
    type Protocol = dope_tls::Wire<'d, dope_tls::Server<'d>, run::Http<S>>;
    type Intake = conn::Pick<ROWS, 256>;
    type Pace = run::Limits<S>;
    type Door = conn::Listen<'d, (), N>;

    const BESIDE: bool = false;
}
