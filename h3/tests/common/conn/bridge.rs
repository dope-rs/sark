use sark_core::http::field::metadata::{block, section::rules::RetainRaw};
use std::{fmt, net::Ipv4Addr, time::Instant};

use dope_quic::{
    config::keys::Identity,
    conn::{
        self, Machine, Packets,
        life::{accept, options, tls::clients::Authority},
        output::transmit,
        stream::resident::Origin,
    },
    dope_tls,
    errors::Connect,
    proto::param,
    wire::{packet::cid, stream::Id},
};
use o3::{alloc, buffer::write::consume};
use sark_core::life::{self, audit};
use sark_h3::manifold;

const CID: [u8; 8] = [0x13, 0x37, 0x13, 0x37, 0x13, 0x37, 0x13, 0x37];

type Native<'d> = Machine<'d, 0, Vec<u8>, 0>;

#[derive(Default)]
pub struct Releases(pub Vec<Option<life::Event<Origin, Id>>>);

impl life::Observer<Origin, Id> for Releases {
    fn observe(&mut self, event: life::Event<Origin, Id>) {
        self.0.push(Some(event));
    }

    fn diagnostic<E: fmt::Debug>(&mut self, _: &E) {
        self.0.push(None);
    }

    fn audit(&mut self, _: Origin, _: audit::Snapshot) {
        self.0.push(None);
    }
}

#[derive(Debug)]
pub enum Transfer {
    Output(transmit::Error),
    Input(conn::Error),
}

#[derive(Debug)]
pub enum Build {
    Tls(dope_tls::Error),
    Params(param::Error),
    Options(options::Invalid),
    Id(consume::Error),
    Authority(Connect),
    Accept(Connect),
    Connect(Connect),
    Workspace(alloc::Error),
    Client(Transfer),
    Server(Transfer),
    Ready { client: bool, server: bool },
}
pub struct Pair<'d> {
    pub server: Native<'d>,
    pub client: Native<'d>,
    pub space: conn::Workspace,
}
impl<'d> Pair<'d> {
    pub fn try_send(
        work: &mut conn::Workspace,
        from: &mut Native<'d>,
        into: &mut Native<'d>,
        now: Instant,
    ) -> Result<(), Transfer> {
        let (packets, result) = Packets::new(from).send(now);
        result.map_err(Transfer::Output)?;
        for mut packet in packets {
            Packets::new(into)
                .recv(work, packet.as_mut(), now)
                .map_err(Transfer::Input)?;
        }
        Ok(())
    }

    pub fn try_receive<H: block::Initial>(
        session: &mut manifold::Session<'d, RetainRaw, H>,
        quic: &mut Native<'d>,
    ) -> Result<(), manifold::Error> {
        quic.access(|mut scope| {
            while let Some(event) = scope.receiver().poll_event() {
                session.ingress().ingest(&mut scope, event.into())?;
            }
            Ok(())
        })
    }

    pub fn try_config() -> Result<options::Options, Build> {
        let params = param::Set::builder()
            .idle_ms(30_000)
            .initial_data(1 << 20)
            .local_bidi(1 << 20)
            .remote_bidi(1 << 20)
            .stream_uni(1 << 20)
            .bidi_count(8)
            .uni_count(8)
            .try_build()
            .map_err(Build::Params)?;
        options::Options::try_from(params).map_err(Build::Options)
    }
    pub fn try_new() -> Result<Self, Build> {
        Self::try_with(Self::try_config()?, Self::try_config()?)
    }
    pub fn try_with(accept: options::Options, connect: options::Options) -> Result<Self, Build> {
        let identity = Identity::from_seed(&[0x51; 32]).map_err(Build::Tls)?;
        let pubkey = identity.public_key();
        let cid = cid::Id::try_from(CID).map_err(Build::Id)?;
        let config = identity.server().map_err(Build::Tls)?;
        let mut server = accept::Authority::<0>::new(config, accept)
            .map_err(Build::Authority)?
            .accept::<Vec<u8>>(accept::Ids::initial(cid, cid, cid))
            .map_err(Build::Accept)?;
        let client = Identity::client(pubkey).map_err(Build::Tls)?;
        let mut client = Authority::try_new((client, Ipv4Addr::LOCALHOST))
            .map_err(|error| Build::Tls(error.into()))?
            .connect::<0, Vec<u8>>(cid, cid, connect)
            .map_err(Build::Connect)?;
        let now = Instant::now();
        let mut space = conn::Workspace::try_new().map_err(Build::Workspace)?;
        for _ in 0..3 {
            Self::try_send(&mut space, &mut client, &mut server, now).map_err(Build::Client)?;
            Self::try_send(&mut space, &mut server, &mut client, now).map_err(Build::Server)?;
        }
        let ready = (
            client.view().output().lifecycle.state.is_ready(),
            server.view().output().lifecycle.state.is_ready(),
        );
        if ready != (true, true) {
            return Err(Build::Ready {
                client: ready.0,
                server: ready.1,
            });
        }
        Ok(Self {
            server,
            client,
            space,
        })
    }
    pub fn try_credit(credit: u64) -> Result<options::Options, Build> {
        let config = Self::try_config()?;
        let params = config
            .params()
            .to_builder()
            .initial_data(credit)
            .remote_bidi(credit)
            .try_build();
        let params = params.map_err(Build::Params)?;
        let mut config = options::Config::from(config);
        config.path.params = params;
        options::Options::try_from(config).map_err(Build::Options)
    }
}
