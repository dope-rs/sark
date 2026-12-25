use crate::{around, host, run};
use dope_fiber::{ask, resource};
use dope_manifold::{keep, log};
use std::{fmt, num, path};

pub trait Server: for<'d> sark::App<'d, Host = crate::Host<'d, Self>> + 'static {
    type Policy: run::Policy;
    /// who makes its TLS; `()`: nobody, it speaks in the clear
    type Tls: dope_quic::Tls;
    type Inputs: Sync;
    type Log: log::Log;
    type Access: around::Access<Self::Log>;
    /// what a worker opens beside its connections
    type Pools: resource::Resource<Error: fmt::Display>;
    type Asks<'d>: keep::Keep<'d, sark::Host<crate::Host<'d, Self>>>
        + ask::Asks<'d, host::Base<'d, Self>>;

    const PEERS: u32 = <Self::Policy as run::Policy>::PEERS;
    const BODY: usize = 1 << 20;
    const PACKS: bool = true;
    const RATE: Option<run::Rate> = None;
    const CORS: Option<around::Origin> = None;
    const UNCACHED: bool = false;
    /// can a door of HTTP/3 stand beside one under TLS
    const ALT: bool = false;
    const AROUND: bool = Self::RATE.is_some()
        || Self::CORS.is_some()
        || Self::UNCACHED
        || <Self::Access as around::Access<Self::Log>>::ON;

    fn doors(inputs: &Self::Inputs) -> Vec<sark::Listener>;

    /// the files of its certificate and of the key
    fn cert(_: &Self::Inputs) -> Option<(path::PathBuf, path::PathBuf)> {
        None
    }

    fn ready(_: &Self::Inputs, _: impl fmt::Display) -> Result<run::Ready, run::Error> {
        Ok(run::Ready::File(None))
    }

    fn workers(_: &Self::Inputs) -> Option<num::NonZeroUsize> {
        None
    }

    fn configs(inputs: &Self::Inputs) -> <Self::Pools as resource::Resource>::Config<'_>;

    fn open(inputs: &Self::Inputs, pools: Self::Pools) -> Result<Self, sark::Error>;

    fn run<const N: usize>(inputs: Self::Inputs) -> Result<(), run::Error>
    where
        Self: for<'d> run::Opens<'d, N>,
    {
        use crate::run::work::Work;
        use dope_runtime::Process;
        let process = Process::current(Self::workers(&inputs))
            .map_err(|cause| run::Error::new("cannot start the workers", cause))?;
        let mut paths = Vec::new();
        let result = Work::<Self, N>::launch(&inputs, process, &mut paths);
        let gone = paths.iter().map(|path| {
            let what = format_args!("cannot remove {}", path.as_path().display());
            path.clear().map_err(|cause| run::Error::new(what, cause))
        });
        gone.fold(result, Result::and)
    }
}
