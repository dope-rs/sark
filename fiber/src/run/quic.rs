use crate::run::{self, work};
use dope::queue;
use dope_manifold::{conn, io::layer, post};
use dope_quic::endpoint;
use std::{net, num, os::fd, path};

/// datagrams of one worker that land at once
const LANDS: usize = 1024;
/// pages for those that go out
const PAGES: u32 = 4096;
/// all of these pages, and the buffer of the socket
const ROOM: u64 = (LANDS as u64 + PAGES as u64) * (2 << 10) + (8 << 20);

/// with one stream of our own beside those of the peer
type Server<'d, S> =
    endpoint::Endpoint<'d, sark_h3::Server<S, run::Limits<S>>, { sark_h3::STREAMS + 1 }, 16384>;
pub(super) type Ports<'d, S, const N: usize> =
    post::Posts<'d, Server<'d, S>, work::After<'d, S, N>, LANDS>;
/// the same where there is QUIC
pub(super) type Post<'d, S, const N: usize> =
    <<S as run::Server>::Tls as dope_quic::Tls>::Post<'d, work::After<'d, S, N>, Ports<'d, S, N>>;
pub(super) type Bed<'d, S, const N: usize> = post::Bed<'d, work::After<'d, S, N>>;
pub(super) type Rooms = Option<post::Rooms<LANDS>>;

/// the socket of one worker for HTTP/3
pub(super) struct Quic {
    file: fd::OwnedFd,
    worker: endpoint::Worker,
    alpn: &'static [&'static [u8]],
    reset: endpoint::Reset,
}

/// the same tokens after a restart, for they are made of the server's key and of where it listens
fn reset(key: &path::Path, local: net::SocketAddr) -> Result<endpoint::Reset, run::Error> {
    use dope_sys::System;
    let host = System::host()
        .map_err(|cause| run::Error::new("cannot read the name of the host", cause))?;
    endpoint::Reset::read(key, &format!("{host} {local}")).map_err(run::Error::tls)
}

impl Quic {
    pub(super) fn bind(
        addr: net::SocketAddr,
        workers: num::NonZeroUsize,
        key: &path::Path,
        alpn: &'static [&'static [u8]],
    ) -> Result<(net::SocketAddr, Vec<Self>), run::Error> {
        use dope::datagram;
        use std::num::NonZeroU16;
        let count = NonZeroU16::try_from(workers)
            .map_err(|_cause| run::Error::door(addr, "HTTP/3 goes to 65535 workers at most"))?;
        let quic = datagram::Quic { count, ahead: 0 };
        let (files, local) = quic
            .bind(addr)
            .map_err(|cause| run::Error::door(addr, cause))?;
        let reset = reset(key, local)?;
        let many = files.len() as u16;
        let mut doors = Vec::with_capacity(files.len());
        for (at, file) in files.into_iter().enumerate() {
            let worker = endpoint::Worker::new(at as u16, many)
                .ok_or_else(|| run::Error::door(addr, format_args!("no worker for socket {at}")))?;
            doors.push(Self {
                file,
                worker,
                alpn,
                reset: reset.clone(),
            });
        }
        Ok((local, doors))
    }

    /// what it serves with behind the door of a worker
    pub(super) fn serve<S: run::Server>(
        &self,
        door: &<S::Tls as layer::Server>::Door,
    ) -> Option<endpoint::Serve> {
        use dope_quic::Tls as _;
        S::Tls::serve(door, self.alpn, self.reset.clone())
    }

    pub(super) fn mount<'d, S: run::Server, const N: usize>(
        self,
        serve: endpoint::Serve,
        (rooms, bed): (&'d mut Rooms, &'d mut Bed<'d, S, N>),
        ring: &mut queue::Ring<'d>,
        (slot, purse): (queue::Slot<'d>, &'d conn::Purse),
        host: &mut sark::Host<crate::Host<'d, S>>,
    ) -> Result<Option<Post<'d, S, N>>, run::Error> {
        use dope::random::Seed;
        use dope_quic::{Tls as _, endpoint::Plan};
        use std::os::fd::AsFd as _;
        let pages = u64::from(PAGES) * purse.buy(ROOM) / ROOM;
        let server = Server::<S>::new(Plan {
            seed: Seed::new()
                .map_err(|cause| run::Error::new("the kernel gives no random bytes", cause))?,
            worker: self.worker,
            serve: Some(serve),
            dial: None,
            purse: Some(purse),
        })
        .map_err(|cause| run::Error::new("cannot start QUIC", cause))?;
        ring.install(slot, self.file.as_fd())
            .map_err(|cause| run::Error::new("cannot give a socket to its worker", cause))?;
        let sends = {
            use std::num::NonZeroU8;
            NonZeroU8::MIN.saturating_add(127)
        };
        let mail = post::Rooms::new::<Server<S>>(pages as u32, sends).map_err(|cause| {
            run::Error::new("the kernel has no memory for the datagrams", cause)
        })?;
        let ports = rooms
            .insert(mail)
            .mount(bed, ring, slot, server, host)
            .map_err(run::Error::rows)?;
        Ok(S::Tls::post(ports))
    }
}
