use crate::run::{self, every, quic};
use dope::{limit, queue, socket, wake};
use dope_fiber::resource;
use dope_manifold::{conn, io::layer, worker};
use o3::proof::region;
use std::{io, mem, num, os::fd};

pub(super) type Rows<'d, S, const N: usize> = conn::Conns<'d, run::Site<S, N>, worker::Zero>;
pub(super) type After<'d, S, const N: usize> = worker::After<worker::Zero, Rows<'d, S, N>>;
type Doors<'d, S, const N: usize> =
    worker::After<worker::Zero, (Rows<'d, S, N>, Option<quic::Post<'d, S, N>>)>;
/// where the resources of a server stand on the ring: behind its doors and its jobs
pub(super) type Behind<'d, S, const N: usize> =
    worker::After<Doors<'d, S, N>, <S as every::Every<'d>>::Jobs<Doors<'d, S, N>>>;

/// a socket that a worker listens on, for TCP or of a path
struct Door {
    file: fd::OwnedFd,
    /// protocols under TLS, none without
    alpn: &'static [&'static [u8]],
    is_two: bool,
    accepts: u32,
}

impl Door {
    /// one for each worker; where all hear one line, each takes a single guest at a time
    fn deal(
        crews: &mut [Vec<Self>],
        doors: &mut socket::Doors,
        alpn: &'static [&'static [u8]],
        is_two: bool,
    ) -> io::Result<()> {
        match doors {
            socket::Doors::Each(files) => {
                for (crew, file) in crews.iter_mut().zip(files.drain(..)) {
                    crew.push(Self {
                        file,
                        alpn,
                        is_two,
                        accepts: 256,
                    });
                }
            }
            socket::Doors::One(file) => {
                for crew in crews {
                    crew.push(Self {
                        file: file.try_clone()?,
                        alpn,
                        is_two,
                        accepts: 1,
                    });
                }
            }
        }
        Ok(())
    }
}

/// what the TLS of one worker has read, and its socket for HTTP/3
struct Tls<S: run::Server> {
    keys: <S::Tls as layer::Server>::Keys<S::Log>,
    quic: Option<run::quic::Quic>,
}

pub(super) struct Work<'run, S: run::Server, const N: usize> {
    inputs: &'run S::Inputs,
    doors: Vec<Door>,
    /// where it speaks HTTP/3, if it does
    near: Option<u16>,
    tls: Option<Tls<S>>,
    rows: num::NonZeroU32,
    files: num::NonZeroU32,
    /// its part of the memory
    cut: limit::Purse,
}

impl<'run, S: for<'x> run::Opens<'x, N>, const N: usize> Work<'run, S, N> {
    pub(super) fn launch(
        inputs: &'run S::Inputs,
        process: dope_runtime::Process,
        paths: &mut Vec<socket::Unix>,
    ) -> Result<(), run::Error> {
        use dope::{
            limit::Table,
            socket::{Backlog, option::Set},
        };
        use dope_fiber::resource::Faults;
        use sark::Listener;
        let peers = S::PEERS;
        let ports = S::doors(inputs);
        let doors = ports.len();
        const {
            use crate::run::site::ROWS;
            assert!(N > 0 && N <= 8, "a server has one to eight doors");
            assert!(
                S::PEERS >= N as u32 && S::PEERS <= ROWS,
                "peers is less than the doors or more than 131072"
            );
        }
        if doors == 0 || doors > N {
            return Err(run::Error::new(
                "cannot listen",
                format_args!("{doors} listeners are given, a server has 1 to {N}"),
            ));
        }
        let more = <S::Pools as resource::Resource>::rows(S::configs(inputs), process.count())
            .map_err(run::Error::resource)?;
        Faults::of::<S::Pools, S::Log>(S::configs(inputs)).map_err(run::Error::resource)?;
        let has_tls = ports.iter().any(|door| !door.alpn().is_empty());
        let cut = {
            let workers = num::NonZeroU32::try_from(process.count());
            let workers = workers.unwrap_or(num::NonZeroU32::MAX);
            let wanted = num::NonZeroU32::MIN.saturating_add(peers - 1);
            let all = ports.iter().all(|door| !door.alpn().is_empty());
            let is_tcp = |door: &&Listener| !matches!(door, Listener::H3(_) | Listener::Unix(_));
            let doors = ports.iter().filter(is_tcp).count() as u32;
            let doors = num::NonZeroU32::MIN.saturating_add(doors.saturating_sub(1));
            let need = run::Site::<S, N>::need([all, has_tls]);
            limit::Purse::claim(workers, wanted, doors, need)
        };
        let most = cut.house.rows.max(N as u32);
        let table = Table::claim(doors as u32 + N as u32 + 1 + more, most - N as u32)
            .map_err(|cause| run::Error::new("cannot get the file descriptors", cause))?;
        let rows = num::NonZeroU32::MIN.saturating_add(table.more + N as u32 - 1);
        let is_short = table.more < table.all;
        // a number that nobody has asked for is no news
        let is_asked = {
            use crate::run::Public;
            peers != <Public as run::Policy>::PEERS
        };
        if rows.get() < peers && (is_short || is_asked) {
            use dope_manifold::log::Log as _;
            use std::fmt::from_fn;
            let why = from_fn(|f| match is_short {
                true => write!(f, "this process may have {} descriptors", table.places),
                false => f.write_str("there is no memory for more"),
            });
            S::Log::warn(format_args!(
                "{rows} connections for each worker, not {peers}: {why}"
            ));
        }
        let count = process.count().get();
        let mut tls = Vec::new();
        let mut key = None;
        if has_tls {
            use dope_manifold::io::layer::Server as _;
            let (cert, own) = S::cert(inputs).ok_or_else(bare)?;
            for _ in 0..count {
                let keys = S::Tls::read(&cert, &own).map_err(run::Error::tls)?;
                tls.push(Tls { keys, quic: None });
            }
            key = Some(own);
        }
        use std::iter::repeat_with;
        let crew = || Vec::with_capacity(doors);
        let mut crews: Vec<Vec<Door>> = repeat_with(crew).take(count).collect();
        let mut ready = None;
        let mut stands = ports.clone();
        let mut tcp = Vec::with_capacity(doors);
        let mut kinds = Vec::with_capacity(doors);
        for (at, door) in ports.into_iter().enumerate() {
            let alpn = door.alpn();
            let is_two = matches!(door, Listener::H2(_) | Listener::H2c(_));
            match door {
                Listener::Http(addr)
                | Listener::Https(addr)
                | Listener::H1(addr)
                | Listener::H2(addr)
                | Listener::H2c(addr) => {
                    tcp.push(addr);
                    kinds.push((at, alpn, is_two));
                }
                Listener::Unix(path) => {
                    let name = path.display();
                    let unix = socket::Unix::try_from(path.as_path())
                        .map_err(|cause| run::Error::door(&name, cause))?;
                    let mut doors = unix
                        .open(Backlog::of(cut.line), &Set::EMPTY)
                        .map(socket::Doors::One)
                        .map_err(|cause| run::Error::door(&name, cause))?;
                    paths.push(unix);
                    Door::deal(&mut crews, &mut doors, alpn, is_two)
                        .map_err(|cause| run::Error::door(&name, cause))?;
                    if at == 0 {
                        ready = Some(S::ready(inputs, &name)?);
                    }
                }
                Listener::H3(addr) => {
                    if tls.iter().any(|tls| tls.quic.is_some()) {
                        let why = "a server has one listener for HTTP/3";
                        return Err(run::Error::door(addr, why));
                    }
                    let key = key.as_ref().ok_or_else(bare)?;
                    let (local, files) = run::quic::Quic::bind(addr, process.count(), key, alpn)?;
                    if files.len() < count {
                        use dope_manifold::log::Log as _;
                        S::Log::warn(format_args!(
                            "{local}: one worker of {count} serves HTTP/3, this kernel leads no packet to the others"
                        ));
                    }
                    for (tls, quic) in tls.iter_mut().zip(files) {
                        tls.quic = Some(quic);
                    }
                    stands[at] = Listener::H3(local);
                    if at == 0 {
                        ready = Some(S::ready(inputs, local)?);
                    }
                }
            }
        }
        let line = cut.line.get() / (tcp.len() as u32).max(1);
        let door = socket::Door {
            depth: Backlog::of(num::NonZeroU32::MIN.saturating_add(line.saturating_sub(1))),
            options: &Set::serve(<S::Policy as run::Policy>::ALIVE),
        };
        let open = door
            .all(&tcp, process.count())
            .map_err(|(addr, cause)| run::Error::door(addr, cause))?;
        for ((at, alpn, is_two), (mut doors, local)) in kinds.into_iter().zip(open) {
            Door::deal(&mut crews, &mut doors, alpn, is_two)
                .map_err(|cause| run::Error::door(local, cause))?;
            if let Listener::Http(addr)
            | Listener::Https(addr)
            | Listener::H1(addr)
            | Listener::H2(addr)
            | Listener::H2c(addr) = &mut stands[at]
            {
                *addr = local;
            }
            if at == 0 {
                ready = Some(S::ready(inputs, local)?);
            }
        }
        let mut near = stands.iter().filter_map(|door| match door {
            Listener::H3(addr) => Some(addr.port()),
            _ => None,
        });
        let near = near
            .next()
            .filter(|_port| const { <S as run::Server>::ALT });
        let mut tls = tls.into_iter();
        let jobs = crews.into_iter().map(|doors| Self {
            inputs,
            doors,
            near,
            tls: tls.next(),
            rows,
            files: table.places,
            cut,
        });
        use crate::run::ready::Stands;
        process
            .run(jobs, Stands::<S::Log>::new(stands, (count, rows), ready))
            .map_err(|cause| run::Error::new("cannot start the workers", cause))
    }
}

fn bare() -> run::Error {
    run::Error::tls("the server names none, as in tls = dope_tls::Rustls, cert = .., key = ..")
}

impl<S: for<'x> run::Opens<'x, N>, const N: usize> dope_runtime::Job for Work<'_, S, N> {
    type Error = run::Error;

    fn run(self, seat: dope_runtime::Seat<'_>) -> Result<(), run::Error> {
        use dope_sys::ring::{Depth, Plan};
        let mut store = (
            (
                conn::Rooms::new::<run::Site<S, N>>(self.rows).map_err(|cause| {
                    run::Error::new("the kernel has no memory for the connections", cause)
                })?,
                None,
            ),
            wake::Bell::new().map_err(|_starved| run::Error::worker("no memory for its bell"))?,
            dope_fiber::Lease::take()
                .ok_or_else(|| run::Error::worker("a program runs on this thread already"))?,
            <S::Pools as resource::Resource>::Store::default(),
            None,
            None,
        );
        let plan = Plan {
            entries: Depth::fixed::<4096>(),
            returns: Depth::fixed::<16384>(),
            files: self.files,
        };
        queue::Ring::mount(&plan, &mut store, Start { work: self, seat })
            .map_err(|cause| run::Error::new("cannot open the ring of a worker", cause))?
    }
}

struct Start<'run, S: run::Server, const N: usize> {
    work: Work<'run, S, N>,
    seat: dope_runtime::Seat<'run>,
}

type Place<'d, S, const N: usize> = <<S as run::Server>::Pools as resource::Mount<
    'd,
    Behind<'d, S, N>,
    crate::host::Base<'d, S>,
>>::Place;

impl<S: for<'x> run::Opens<'x, N>, const N: usize> queue::Start for Start<'_, S, N> {
    type Store = (
        (conn::Rooms, quic::Rooms),
        wake::Bell,
        dope_fiber::Lease,
        <S::Pools as resource::Resource>::Store,
        Option<conn::Purse>,
        Option<S>,
    );
    type Bed<'d>
        = (
        (
            (
                conn::Bed<'d, run::Site<S, N>, worker::Zero>,
                quic::Bed<'d, S, N>,
            ),
            mem::MaybeUninit<<S::Tls as layer::Server>::Line<'d>>,
        ),
        (<S::Pools as resource::Resource>::Bed<'d>, Place<'d, S, N>),
    )
    where
        Self: 'd;
    type Out = Result<(), run::Error>;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        region: region::Sprout<'d, ()>,
        ((rooms, mail), bell, lease, store, purse, app): &'d mut Self::Store,
        (((bed, tray), line), (parts, place)): &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::run::within::Within;
        use dope::random::Seed;
        use dope_fiber::{Gate, resource::Site};
        use dope_manifold::{
            conn::{Listen, Miss},
            io::layer::Server as _,
            worker::Worker,
        };
        use sark::{Clock, Spare, press::Press};
        use std::os::fd::AsFd as _;
        let Work {
            inputs,
            doors,
            near,
            tls,
            cut,
            ..
        } = self.work;
        let (mut base, mut quic) = (None, None);
        if let Some(Tls { keys, quic: own }) = tls {
            let door = S::Tls::door(keys).map_err(run::Error::tls)?;
            quic = own.and_then(|quic| Some((quic.serve::<S>(&door)?, quic)));
            base = Some(door);
        }
        let tcp = doors.len() as u32;
        let slots = ring
            .files(tcp + u32::from(quic.is_some()))
            .ok_or_else(|| run::Error::rows(Miss::Files))?;
        let line = &*line.write(Default::default());
        let mut places = Vec::with_capacity(doors.len());
        let mut ports = Vec::with_capacity(doors.len());
        let mut rests = Vec::with_capacity(doors.len());
        for (at, door) in doors.into_iter().enumerate() {
            use crate::run::Port;
            use dope::limit::House;
            let slot = slots.at(at as u32);
            ring.install(slot, door.file.as_fd())
                .map_err(|cause| run::Error::new("cannot give a socket to its worker", cause))?;
            places.push((slot, door.accepts));
            let rest = run::Site::<S, N>::rest(!door.alpn.is_empty());
            rests.push(House::row(rest));
            let mut tls = None;
            if let Some(base) = &base
                && !door.alpn.is_empty()
            {
                tls = Some(S::Tls::side(base, door.alpn, line));
            }
            ports.push(Port {
                tls,
                is_two: door.is_two,
            });
        }
        let gate = Gate::open(lease);
        let seed = Seed::new()
            .map_err(|cause| run::Error::new("the kernel gives no random bytes", cause))?;
        let purse = &*purse.insert(conn::Purse::new(cut, &seed));
        let site = Site::new::<S::Pools>((self.seat.share, Some(purse)), &gate, &seed, region);
        let own = <S::Pools as resource::Resource>::open(S::configs(inputs), site, store, parts)
            .map_err(run::Error::resource)?;
        let disk = resource::Resource::disk(&own.handle);
        let state = S::open(inputs, own.handle).map_err(|cause| {
            run::Error::new("the server's state was refused", format_args!("{cause:#}"))
        })?;
        let app = app.insert(state);
        let level = const {
            let level = <S::Policy as run::Policy>::LEVEL;
            assert!(
                matches!(level, -1..=12),
                "LEVEL is one of gzip, from -1 to 12"
            );
            level
        };
        let _coder = purse.buy(Press::ROOM as u64);
        let mut clock = Clock::new(ring.now());
        clock.alt = near.map(|port| {
            use sark::{head::Name, reply::Line};
            let line = Line::new(Name::new("alt-svc"), &format!("h3=\":{port}\""));
            &*Box::leak(Box::new(line))
        });
        let mut host = sark::Host::new(
            crate::Host::new(
                app,
                (crate::host::Base::<S>::new(gate, own.part), disk),
                ports,
                (cut.house.rows, purse),
                &seed,
            ),
            Press::new(level).ok_or_else(|| run::Error::worker("no memory to pack its answers"))?,
            clock,
            purse.buy(Spare::ROOM as u64) as usize,
        );
        let rows = rooms
            .mount(
                bed,
                ring,
                Listen::new(places, (), purse).rests(rests),
                &mut host,
            )
            .map_err(run::Error::rows)?;
        let posts = match quic {
            Some((serve, quic)) => {
                let slot = (slots.at(tcp), purse);
                quic.mount::<S, N>(serve, (mail, tray), ring, slot, &mut host)?
            }
            None => None,
        };
        let own = host
            .app
            .base
            .mount::<Behind<'d, S, N>, _>(own.door, place, ring)
            .map_err(run::Error::rows)?;
        let jobs = host.app.app.every::<Doors<'d, S, N>>(&mut host.app.base);
        let kinds = ((rows, posts), Within::new((jobs, own)));
        let mut worker = Worker {
            ring,
            bell,
            kinds,
            host,
        };
        worker
            .watch(self.seat.stop)
            .map_err(|cause| run::Error::new("cannot watch for the end", cause))?;
        self.seat
            .ready
            .tell()
            .map_err(|cause| run::Error::new("cannot say that a worker is ready", cause))?;
        worker.run();
        Ok(())
    }
}
