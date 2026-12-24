use crate::shop;
use dope::{queue, timer, wake};
use dope_manifold::{conn, io, worker};
use o3::proof::region;
use std::{net, num};

/// the limits of time of a server that is tried
struct Site;

impl io::Pace for Site {
    const READ: timer::Span = timer::Span::ms(1300);
    const WAIT: timer::Span = timer::Span::ms(1000);
    const SEND: timer::Span = timer::Span::ms(1000);
    const SHUT: Option<timer::Span> = Some(timer::Span::ms(500));
    const UNITS: u32 = 16;
}

impl<'d> conn::Kind<'d> for Site {
    type Protocol = sark_h1::Server<shop::Shop, Self>;
    type Intake = conn::Own<64>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

struct Start(net::TcpListener);

impl queue::Start for Start {
    type Store = (conn::Rooms, wake::Bell);
    type Bed<'d> = conn::Bed<'d, Site, worker::Zero>;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        (rooms, bell): &'d mut Self::Store,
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
        );
        let door = conn::Listen::new([(slot, 1)], (), num::NonZeroU32::MIN);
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
pub(super) fn serve() -> net::SocketAddr {
    use std::thread::spawn;
    let door = net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
    let address = door.local_addr().expect("address");
    spawn(move || {
        use dope_sys::ring::{Depth, Plan};
        let rows = num::NonZeroU32::new(64).expect("rows");
        let mut store = (
            conn::Rooms::new::<Site>(rows).expect("rooms"),
            wake::Bell::new().expect("bell"),
        );
        let plan = Plan {
            entries: Depth::fixed::<128>(),
            returns: Depth::fixed::<256>(),
            files: num::NonZeroU32::new(70).expect("files"),
        };
        queue::Ring::mount(&plan, &mut store, Start(door)).expect("ring");
    });
    address
}
