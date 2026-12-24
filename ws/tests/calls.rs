pub mod common;

use dope::timer;
use dope_fiber::{ask, resource, time};
use dope_manifold::{conn, desk, io};
use dope_sys::kernel;
use dope_test::ws;
use sark_ws::client;
use std::{convert, fmt, marker, net, num, ops};

struct Calls;

struct Own {
    keys: client::Keys,
    count: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Miss {
    Unsent(client::Over),
    Open(client::Over),
    Late,
    Full,
}

impl From<client::Over> for Miss {
    fn from(why: client::Over) -> Self {
        Self::Unsent(why)
    }
}

impl From<desk::Miss> for Miss {
    fn from(why: desk::Miss) -> Self {
        client::Over::from(why).into()
    }
}

impl From<dope_dns::Fault> for Miss {
    fn from(why: dope_dns::Fault) -> Self {
        client::Over::from(why).into()
    }
}

impl From<dope_tls::Fault> for Miss {
    fn from(why: dope_tls::Fault) -> Self {
        client::Over::from(why).into()
    }
}

impl From<time::Elapsed> for Miss {
    fn from(_: time::Elapsed) -> Self {
        Self::Late
    }
}

impl From<ask::Full> for Miss {
    fn from(_: ask::Full) -> Self {
        Self::Full
    }
}

impl fmt::Display for Miss {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl desk::Pool for Calls {
    type Query = ();
    type Reply = ();
    type Fault = Miss;
    type Pin = convert::Infallible;
    type Own = Own;
    const DEPTH: usize = 4;
    const ENDLESS: bool = false;
    const MOST: u32 = 1 << 16;
    const UP: usize = 1 << 16;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(20), timer::Span::ms(1000));
    const WARM: bool = false;

    fn sent(fault: Miss) -> Miss {
        match fault {
            Miss::Unsent(why) => Miss::Open(why),
            other => other,
        }
    }
}

struct Call<'a>(&'a str);

impl ask::Note<Miss> for Call<'_> {
    fn note(&self, _: usize, space: &mut io::Space<'_, io::Apart>) -> Result<Option<usize>, Miss> {
        space.put(self.0.as_bytes()).map_err(|_stall| Miss::Full)?;
        Ok(None)
    }
}

impl ask::Shape<Calls> for Call<'_> {
    type Up = ask::Noted;
    type View<'l> = &'l [u8];
    type Owned = Vec<u8>;
    type Error = Miss;

    fn view((): (), bytes: &[u8]) -> Result<&[u8], Miss> {
        Ok(bytes)
    }

    fn to_owned(view: &[u8]) -> Result<Vec<u8>, Miss> {
        Ok(view.to_vec())
    }
}

struct Lane<'d, H, I> {
    socket: Option<client::Socket>,
    held: Vec<desk::Tag<'d, Calls>>,
    host: marker::PhantomData<fn(&mut H, I)>,
}

impl<'d, H: desk::Lend<'d, Calls, I>, I> conn::Kind<'d> for Lane<'d, H, I> {
    type Protocol = dope_tls::Wire<'d, dope_tls::Client, Self>;
    type Intake = conn::Own<16>;
    type Door = desk::Dial<'d, Calls, I>;
    type Pace = Self;
    const BESIDE: bool = true;
}

impl<H, I> io::Pace for Lane<'_, H, I> {
    const READ: timer::Span = timer::Span::NEVER;
    const SHUT: Option<timer::Span> = None;
}

impl<'d, H: desk::Lend<'d, Calls, I>, I> dope_tls::Secure<'d, dope_tls::Client> for Lane<'d, H, I> {
    fn tls(_: &mut H, _: &mut Self::Hold, _: u8) -> Option<dope_tls::Client> {
        None
    }
}

impl<'d, H: desk::Lend<'d, Calls, I>, I> desk::Carry<'d, Calls> for Lane<'d, H, I> {
    fn blame(cause: io::Cause<&client::Over>) -> Miss {
        use sark_ws::client::Fault;
        match cause {
            io::Cause::Protocol(why) => (*why).into(),
            io::Cause::Native(code) => desk::Miss::Refused(code).into(),
            io::Cause::Late => client::Over::from(Fault::Late).into(),
            _ => desk::Miss::Lost.into(),
        }
    }
}

impl<'d, H: desk::Lend<'d, Calls, I>, I> io::Protocol<'d> for Lane<'d, H, I> {
    type Host = H;
    type Hold = desk::Lane<'d, Calls>;
    type Work = ();
    type Load = &'d [u8];
    type Error = client::Over;
    const RX: usize = 8192;
    const TX: usize = 8192;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut H, _: &mut Self::Hold, _: io::Origin<'_>) -> Self {
        Self {
            socket: None,
            held: Vec::new(),
            host: marker::PhantomData,
        }
    }

    fn turn<P: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            host, hold, mut io, ..
        }: io::Turn<'_, 'd, Self, P>,
    ) -> Result<io::Answer<P>, client::Over> {
        let desk = host.desk();
        let Some(socket) = &mut self.socket else {
            use crate::client::{Ask, Socket};
            desk.own.count += 1;
            let token = format!("Bearer {}", desk.own.count);
            let (socket, key) = Socket::new(desk.own.keys.fork(), 1 << 16, 8192);
            self.socket = Some(socket);
            Ask::new(&mut io.space(), key)
                .get("localhost", "/calls")?
                .header("Authorization", &token)?
                .end()?;
            let due = io.now().after(timer::Span::ms(1000));
            return Ok(io.read().by(due));
        };
        let now = io.now();
        let stop = loop {
            use sark_ws::client::News;
            let (mut input, mut space) = io.split(());
            match socket.hear(&mut input, &mut space, now, now) {
                Ok(News::Open) => hold.clean(desk),
                Ok(News::Message { message, .. }) => {
                    let [tag, text @ ..] = message.bytes() else {
                        continue;
                    };
                    let mut held = self.held.iter();
                    if let Some(at) = held.position(|held| held.number() == tag - b'0') {
                        let tag = self.held.swap_remove(at);
                        tag.whole(desk, text.to_vec(), ());
                    }
                }
                Ok(News::Pong(_)) => {}
                Err(stop) => break stop,
            }
        };
        use dope_manifold::desk::Next;
        while socket.is_open()
            && let Some(Next::Query(pull)) = hold.pull(desk, io.wake())
        {
            let pull = pull.slot();
            let text = [&[b'0' + pull.number()], pull.ask().bytes].concat();
            let (_, space) = io.split(());
            if socket.say(space.apart()).binary(&text).is_err() {
                use dope_manifold::io::{Stall, Why};
                return Ok(io.again(Stall::new(Why::Room)));
            }
            self.held.push(pull.mark(usize::MAX).0);
        }
        use dope::timer::Due;
        stop.answer(io, Due::NONE)
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        if self.socket.as_ref().is_some_and(client::Socket::is_open) {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }
}

#[derive(Clone, Copy)]
struct Client(ask::Handle<Calls>);

impl From<ask::Handle<Calls>> for Client {
    fn from(handle: ask::Handle<Calls>) -> Self {
        Self(handle)
    }
}

#[derive(Debug)]
struct Wrong;

impl From<kernel::Error> for Wrong {
    fn from(_: kernel::Error) -> Self {
        Self
    }
}

impl From<dope::Parse> for Wrong {
    fn from(_: dope::Parse) -> Self {
        Self
    }
}

impl resource::Remote for Client {
    type Config = net::SocketAddr;
    type Error = Wrong;
    type Pool = Calls;
    type Link<'d, H, I> = Lane<'d, H, I>;

    fn most(_: &net::SocketAddr) -> Option<num::NonZeroU32> {
        Some(num::NonZeroU32::MIN)
    }

    fn open(config: &net::SocketAddr) -> Result<resource::Address<Calls>, Wrong> {
        use dope::random::{Domain, Salt, Seed};
        use dope_dns::Target;
        let salt = Salt::from_seed(&Seed::new()?, Domain::new(*b"testcall", 0));
        Ok(resource::Address {
            peer: Target::Peer(config.into()),
            own: Own {
                keys: client::Keys::new(salt),
                count: 0,
            },
        })
    }
}

struct Asker;

#[dope_fiber::service]
impl Asker {
    async fn serve(&mut self, calls: Client) -> Result<(), Miss> {
        let Client(calls) = calls;
        let long = "x".repeat(5000);
        let all = ["a", "b", &long, "d"].map(|text| calls.ask((), Call(text)).into_owned());
        let all: Vec<_> = all.try_join().await?.collect();
        assert_eq!(all, [b"a", b"b", long.as_bytes(), b"d"]);
        let lost = desk::Miss::Lost.into();
        assert_eq!(calls.ask((), Call("lost")).await, Err(Miss::Open(lost)));
        use sark::Status;
        let refused = client::Over::Refused(Status::FORBIDDEN);
        assert_eq!(
            calls.ask((), Call("refused")).await,
            Err(Miss::Unsent(refused))
        );
        assert_eq!(calls.ask((), Call("again")).await?, b"again");
        Ok(())
    }
}

struct Peer(net::TcpStream);

impl Peer {
    fn accept(listen: &net::TcpListener, token: u32) -> Self {
        use std::time::Duration;
        let mut peer = listen.accept().expect("accept").0;
        peer.set_read_timeout(Some(Duration::from_secs(5)))
            .expect("timeout");
        use crate::common::Asked;
        let asked = Asked::read(&mut peer);
        let last = format!("\r\nAuthorization: Bearer {token}\r\n\r\n");
        assert!(asked.0.ends_with(&last));
        let mut peer = Self(peer);
        if token == 2 {
            peer.send(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n");
        } else {
            peer.send(asked.yes().as_bytes());
        }
        peer
    }

    fn send(&mut self, bytes: &[u8]) {
        use std::io::Write as _;
        self.0.write_all(bytes).expect("send");
    }

    fn read(&mut self) -> Vec<u8> {
        let frame = ws::Frame::read(&mut self.0).expect("a frame");
        assert_eq!((frame.code, frame.mask.is_some()), (0x82, true));
        frame.body
    }

    fn answer(&mut self, call: &[u8]) {
        self.send(&ws::Frame::wire(0x82, call, None));
    }
}

#[test]
fn calls() {
    use dope::native::Engine;
    use dope_fiber::Service as _;
    use std::thread::spawn;
    let listen = net::TcpListener::bind("127.0.0.1:0").expect("listen");
    let door = listen.local_addr().expect("door");
    let peer = spawn(move || {
        let mut peer = Peer::accept(&listen, 1);
        let calls = [(); 4].map(|()| peer.read());
        for call in calls.iter().rev() {
            peer.answer(call);
        }
        assert_eq!(peer.read()[1..], *b"lost");
        drop(peer);
        drop(Peer::accept(&listen, 2));
        let mut peer = Peer::accept(&listen, 3);
        let call = peer.read();
        peer.answer(&call);
    });
    let asked = Asker.run::<Engine, (), 4>(&door).expect("run");
    assert_eq!(asked, Ok(()));
    peer.join().expect("peer");
}
