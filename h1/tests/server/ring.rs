use crate::shop;
use dope::{queue, timer, wake};
use dope_manifold::{conn, io, worker};
use o3::proof::region;
use std::net;

/// a server that is tried; one that is not `STRICT` waits for its guests as long as they need
struct Site<const STRICT: bool>;

impl<const STRICT: bool> Site<STRICT> {
    const fn limit(ms: u64) -> timer::Span {
        if STRICT {
            timer::Span::ms(ms)
        } else {
            timer::Span::NEVER
        }
    }
}

impl<const STRICT: bool> io::Pace for Site<STRICT> {
    const READ: timer::Span = Self::limit(1300);
    const WAIT: timer::Span = Self::limit(1000);
    const SEND: timer::Span = Self::limit(1000);
    const SHUT: Option<timer::Span> = Some(Self::limit(500));
    const UNITS: u32 = 16;
}

impl<'d, const STRICT: bool> conn::Kind<'d> for Site<STRICT> {
    type Protocol = sark_h1::Server<shop::Shop, Self>;
    type Intake = conn::Pick<64, 16>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

struct Start<const STRICT: bool>(net::TcpListener);

impl<const STRICT: bool> queue::Start for Start<STRICT> {
    type Store = (conn::Rooms, wake::Bell, conn::Purse);
    type Bed<'d> = conn::Bed<'d, Site<STRICT>, worker::Zero>;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        (rooms, bell, purse): &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use crate::shop::Hold;
        use dope_manifold::worker::Worker;
        use sark::{Clock, Host, press::Press};
        use std::os::fd::AsFd as _;
        let slot = ring.files(1).expect("door").at(0);
        ring.install(slot, self.0.as_fd()).expect("install");
        let mut host = Host::new(
            Hold::default(),
            Press::new(1).expect("press"),
            Clock::new(ring.now()),
            1 << 20,
        );
        let door = conn::Listen::new([(slot, 1)], (), purse);
        let kinds = rooms.mount(bed, ring, door, &mut host).expect("mount");
        Worker {
            ring,
            bell,
            kinds,
            host,
        }
        .run();
    }
}

/// a server on a real ring, in a thread that ends with the program
pub(super) fn serve<const STRICT: bool>() -> net::SocketAddr {
    use dope_test::Server;
    use std::thread::spawn;
    let door = Server::door();
    let address = door.local_addr().expect("address");
    spawn(move || {
        use dope::{
            limit::{Need, Purse},
            random::Seed,
        };
        use dope_sys::ring::{Depth, Plan};
        use std::num::NonZeroU32;
        let rows = NonZeroU32::new(64).expect("rows");
        let need = Need {
            rest: [2 << 10; 2],
            work: 0,
            window: 16 << 10,
        };
        let purse = Purse::cut(1 << 30, NonZeroU32::MIN, rows, need);
        let mut store = (
            conn::Rooms::new::<Site<STRICT>>(rows).expect("rooms"),
            wake::Bell::new().expect("bell"),
            conn::Purse::new(purse, &Seed::from_bytes([7; 16])),
        );
        let plan = Plan {
            entries: Depth::fixed::<128>(),
            returns: Depth::fixed::<256>(),
            files: NonZeroU32::new(70).expect("files"),
        };
        queue::Ring::mount(&plan, &mut store, Start::<STRICT>(door)).expect("ring");
    });
    address
}
