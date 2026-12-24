use crate::run::{self, work};
use dope::queue;
use dope_manifold::{conn, post};
use dope_quic::endpoint;
use dope_tls::{rustls::pki_types, zeroize};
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
pub(super) type Bed<'d, S, const N: usize> = post::Bed<'d, work::After<'d, S, N>>;
pub(super) type Rooms = Option<post::Rooms<LANDS>>;

/// the socket of one worker for HTTP/3
pub(super) struct Quic {
    file: fd::OwnedFd,
    addr: net::SocketAddr,
    worker: endpoint::Worker,
    pub(super) alpn: &'static [&'static [u8]],
    key: zeroize::Zeroizing<pki_types::PrivateKeyDer<'static>>,
}

impl Quic {
    pub(super) fn bind(
        addr: net::SocketAddr,
        workers: num::NonZeroUsize,
        key: &path::Path,
        alpn: &'static [&'static [u8]],
    ) -> Result<(net::SocketAddr, Vec<Self>), run::Error> {
        use dope::datagram;
        use dope_tls::{Invalid, rustls::pki_types::pem::PemObject as _};
        use std::num::NonZeroU16;
        let count = NonZeroU16::try_from(workers)
            .map_err(|_cause| run::Error::door(addr, "HTTP/3 goes to 65535 workers at most"))?;
        let quic = datagram::Quic { count, ahead: 0 };
        let (files, local) = quic
            .bind(addr)
            .map_err(|cause| run::Error::door(addr, cause))?;
        let key = zeroize::Zeroizing::new(
            pki_types::PrivateKeyDer::from_pem_file(key)
                .map_err(|cause| run::Error::tls(Invalid::File(key.into(), cause)))?,
        );
        let mut doors = Vec::with_capacity(files.len());
        for (at, file) in files.into_iter().enumerate() {
            let worker = endpoint::Worker::new(at as u16, count.get())
                .ok_or_else(|| run::Error::door(addr, format_args!("no worker for socket {at}")))?;
            doors.push(Self {
                file,
                addr: local,
                worker,
                alpn,
                key: zeroize::Zeroizing::new(key.clone_key()),
            });
        }
        Ok((local, doors))
    }

    pub(super) fn mount<'d, S: run::Server, const N: usize>(
        self,
        tls: dope_tls::Door,
        (rooms, bed): (&'d mut Rooms, &'d mut Bed<'d, S, N>),
        ring: &mut queue::Ring<'d>,
        (slot, purse): (queue::Slot<'d>, &'d conn::Purse),
        host: &mut sark::Host<crate::Host<'d, S>>,
    ) -> Result<Ports<'d, S, N>, run::Error> {
        use dope::random::Seed;
        use dope_quic::endpoint::{Plan, Reset, Serve, Start};
        use dope_sys::System;
        use std::os::fd::AsFd as _;
        let name = format!(
            "{} {}",
            System::host()
                .map_err(|cause| run::Error::new("cannot read the name of the host", cause))?,
            self.addr
        );
        let reset = Reset::new(self.key.secret_der(), &name)
            .map_err(|cause| run::Error::new("cannot start QUIC", Start::Crypto(cause)))?;
        let pages = u64::from(PAGES) * purse.buy(ROOM) / ROOM;
        let server = Server::<S>::new(Plan {
            seed: Seed::new()
                .map_err(|cause| run::Error::new("the kernel gives no random bytes", cause))?,
            worker: self.worker,
            serve: Some(Serve { tls, reset }),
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
        rooms
            .insert(mail)
            .mount(bed, ring, slot, server, host)
            .map_err(run::Error::rows)
    }
}
