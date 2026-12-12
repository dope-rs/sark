use sark_h3::frame::{self, ErrorCode, Payload};
use std::num::NonZero;
use std::{
    cell::Cell,
    fmt, io, mem,
    net::{SocketAddr, UdpSocket},
    num,
    rc::Rc,
    result,
    time::{Duration, Instant},
};

use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::{demands, errors};
use dope::core::executor::{
    self, Build as _,
    session::{self, PROPAGATE},
    task::storage::fixed::schedule::queue,
};
use dope::core::{
    Backend,
    dope_sys::{engine::shutdown, kernel::Source},
};

use crate::common::{Grant, Reported};
use dope::core::io::datagram;
use dope::manifold::timing;
use dope_quic::config::keys::Identity;
use dope_quic::{
    conn::{
        id,
        life::{
            options::{Invalid, Options},
            tls::clients::Authority,
        },
    },
    proto::{cid, param},
    runtime::{
        endpoint::{
            self, client,
            config::{self, Config},
            server::Plan,
        },
        receive, routing,
    },
    rustls::ServerConfig,
    wire::stream::Id,
};
use dope_test::{
    fibers,
    harness::{GUARD, observe::VecCellExt as _},
    reclaim,
};
use o3::{base::cell::region, depot::arena::slab::key};
use sark_core::{
    deadline::control,
    life,
    life::{mode::Observed, session::Disabled},
};
use sark_h3::{
    conn::options,
    manifold::{
        requests,
        server::{self, failure, rotation, startup},
    },
};
use sark_http::payload::compress::dynamic::hash;
use std::iter::repeat_n;

use crate::common::h3::{
    Client,
    apps::SrvApp,
    probe::Probe,
    proof::{
        CancelAction, Cancellation, Connect, DIALER, Dispatch, Endpoint, Failure, LISTENER, Metric,
        Network, Proof, Readiness, Shared, ledger::Verification, request::Spec,
    },
    runtime::{AsyncRuntime, RunPlan},
};

type Result<'a, T> = result::Result<T, Error<'a>>;
type Planned<'g, Q, P> = Result<'g, (Plan<'g, LISTENER, receive::Retained, Q>, P)>;
type Run = result::Result<(), fibers::Run>;

fn routes(root: region::Seed<'_, ((), ())>) -> (Grant<'_, LISTENER>, Grant<'_, DIALER>) {
    let routes = root.split().1;
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, _) = routes.split();
    let (routes, listener) = routes.split();
    let (_, dialer) = routes.split();
    (listener.rank::<LISTENER>(), dialer.rank::<DIALER>())
}

fn finished(session: &result::Result<Run, session::Error<Run>>) -> Result<'_, ()> {
    session
        .as_ref()
        .map_err(Error::Session)?
        .as_ref()
        .copied()
        .map_err(Error::Run)
}

#[derive(Debug)]
pub enum Error<'a> {
    Overflow(Metric, usize, usize),
    Index(num::TryFromIntError),
    Reserve(io::Error),
    Group(datagram::Error),
    Config(ConfigError),
    Tls(dope_tls::Error),
    Endpoint(endpoint::PlanError),
    Application(server::ConfigError),
    Client(config::Error),
    Capacity(demands::Overflow),
    Claims(errors::Claim),
    Bind(startup::BindError<queue::PrepareError>),
    Dialer(endpoint::BindError),
    Session(&'a session::Error<Run>),
    Run(&'a fibers::Run),
    Create(executor::Kind<'a>),
    Enter {
        cause: shutdown::Failure<<Backend as Source>::Unmap>,
        output: &'a Result<'a, result::Result<Run, session::Error<Run>>>,
    },
    Reclaim(&'a reclaim::Error),
    Reclaimed(&'a [Reported]),
    Proof(Failure),
    Fixture(Vec<Failure>),
    Verification(Verification),
    Response {
        slot: usize,
        actual: &'a [u8],
        expected: &'a [u8],
    },
}

pub struct Scenario<'a> {
    pub name: &'a str,
    pub requests: Vec<Spec<'a>>,
    protocol: options::Config,
    send: Option<NonZero<usize>>,
    pub task_capacity: usize,
    pub cancellation: Option<Cancellation>,
    pub must_finish_before_last: Option<usize>,
    pub linked: usize,
}

pub(crate) fn qpack<'a>(
    mut scenario: Scenario<'a>,
    egress: options::Egress,
    context: &str,
    policy: impl for<'d> control::Policy<'d, key::Handle<requests::Tag>>,
) -> result::Result<(Proof<'a>, Vec<String>), String> {
    let errors = Cell::new(Vec::new());
    scenario.protocol.egress = egress;
    scenario.send = NonZero::new(700);
    let proof = scenario.try_run_with(
        Network::plain,
        Disabled,
        policy,
        |cause| errors.push(format!("{cause:?}")),
        Probe::qpack,
        |outcome| outcome.map_err(|cause| format!("{context}: {cause:?}")),
    )?;
    Ok((proof, errors.take()))
}

impl<'a> Scenario<'a> {
    pub fn run(self) -> result::Result<Proof<'a>, String> {
        self.policies(Disabled, control::Disabled)
    }

    pub fn policies(
        self,
        lifetime: impl for<'d> rotation::Policy<'d>,
        policy: impl for<'d> control::Policy<'d, key::Handle<requests::Tag>>,
    ) -> result::Result<Proof<'a>, String> {
        self.observed(Default::default(), lifetime, policy, |cause| {
            eprintln!("lifecycle diagnostic: {cause:?}")
        })
    }

    pub fn observed(
        mut self,
        protocol: options::Config,
        lifetime: impl for<'d> rotation::Policy<'d>,
        policy: impl for<'d> control::Policy<'d, key::Handle<requests::Tag>>,
        diagnose: impl Fn(&dyn fmt::Debug),
    ) -> result::Result<Proof<'a>, String> {
        let name = self.name;
        self.protocol = protocol;
        self.try_run_with(
            Network::plain,
            lifetime,
            policy,
            diagnose,
            |probe| Ok(Observed::new(probe)),
            |outcome| outcome.map_err(|cause| format!("{name}: {cause:?}")),
        )
    }

    pub fn diagnostics(
        self,
        protocol: options::Config,
    ) -> result::Result<(Proof<'a>, Vec<String>), String> {
        let errors = Cell::new(Vec::new());
        let proof = self.observed(protocol, Disabled, control::Disabled, |cause| {
            errors.push(format!("{cause:?}"))
        });
        Ok((proof?, errors.take()))
    }

    pub fn cancel(mut self, action: CancelAction, ready: Readiness, followup: bool) -> Self {
        self.cancellation = Some(Cancellation {
            action,
            readiness: ready,
        });
        if followup {
            self.requests.push(Spec::quick(Dispatch::AfterCancellation));
        }
        self
    }

    pub fn linked(mut self, count: usize) -> Self {
        self.linked = count;
        self
    }

    pub fn tasks(mut self, count: usize) -> Self {
        self.task_capacity = count;
        self
    }

    pub fn throttle(
        mut self,
        slots: usize,
        wire: usize,
        resident: usize,
    ) -> result::Result<(Proof<'a>, Vec<String>), String> {
        use sark_h3::conn::options::plan::Config;
        use sark_http::field::metadata::block::Connect;
        self.protocol.protocol.extended_connect = Connect::Enabled;
        self.protocol.egress = options::Egress {
            write_capacity: slots,
            wire_bytes: wire,
            resident_bytes: resident,
        };
        let plan = Config::new(self.protocol.clone())
            .map_err(|error| format!("H3 configuration: {error:?}"))?;
        let mut settings = Vec::new();
        plan.settings()
            .encode(&mut settings)
            .map_err(|error| format!("SETTINGS payload: {error:?}"))?;
        let mut control = frame::STREAM_TYPE_CONTROL.pack().as_ref().to_vec();
        Payload::encode(frame::TYPE_SETTINGS, &settings, &mut control)
            .map_err(|error| format!("control frame: {error:?}"))?;

        self.send = Some(NonZero::new(control.len()).ok_or("empty control stream")?);
        let errors = Cell::new(Vec::new());
        let name = self.name;
        let proof = self.try_run_with(
            Network::plain,
            Disabled,
            control::Disabled,
            |cause| errors.push(format!("{cause:?}")),
            Probe::block_uni,
            |outcome| outcome.map_err(|cause| format!("{name}: {cause:?}")),
        );
        Ok((proof?, errors.take()))
    }

    pub fn pending_head(
        action: Option<CancelAction>,
        fixed: bool,
        slots: usize,
        wire: usize,
        resident: usize,
    ) -> result::Result<(Proof<'a>, Vec<String>), String> {
        use o3::base::time::Positive;
        use sark_core::deadline::{Phase, config::Config};
        let head = action != Some(CancelAction::StopSending);
        let mut blocker = Spec::new(b"/async/stream/two_park", b"");
        blocker.read_after_polls = None;
        let pending = Spec::new(
            if fixed {
                b"/async/qpack/fixed"
            } else {
                b"/async/qpack"
            },
            b"q",
        );
        let mut requests = if head {
            vec![pending, blocker]
        } else {
            vec![blocker, pending.serves(b"q")]
        };
        let mut timers = Config::new(Phase::Total, Positive::from_secs::<1>());
        match action {
            None => {
                timers = timers.with(Phase::ResponseAdmission, Positive::from_millis::<250>());
                for request in &mut requests {
                    request.expect.error = Some(ErrorCode::RequestCancelled);
                }
            }
            Some(CancelAction::QpackAcknowledgment | CancelAction::QpackIncrement) => {
                for request in &mut requests {
                    request.expect.connection_closed = true;
                }
            }
            Some(_) if head => {
                requests[1].expect.error = Some(ErrorCode::RequestCancelled);
                requests.push(
                    Spec::new(b"/async/qpack", b"q")
                        .serves(b"q")
                        .after(Dispatch::AfterCancellation),
                );
            }
            Some(_) => {}
        }
        let mut scenario = Scenario::new("pending-response-head", requests)
            .tasks(2)
            .linked(usize::from(fixed));
        scenario.cancellation = action.map(|action| Cancellation {
            action,
            readiness: Readiness::TaskPollReady(usize::from(!head)),
        });
        qpack(
            scenario,
            options::Egress {
                write_capacity: slots,
                wire_bytes: wire,
                resident_bytes: resident,
            },
            "pending response head",
            timers,
        )
    }

    pub fn quiet(
        mut self,
        streams: u64,
        age: Duration,
        drain: Duration,
        send: Option<num::NonZero<usize>>,
    ) -> result::Result<Vec<String>, String> {
        use sark_core::life::session::Config;
        let name = self.name;
        let errors = Cell::new(Vec::new());
        let policy = Config::try_new(age, drain).map_err(|error| format!("lifetime: {error:?}"))?;
        self.send = send;
        self.try_run_with(
            Network::plain,
            policy,
            control::Disabled,
            |cause| errors.push(format!("{cause:?}")),
            |probe| probe.limit_uni(streams),
            |outcome| match outcome {
                Err(Error::Fixture(causes))
                    if matches!(
                        causes.as_slice(),
                        [Failure::Scenario(cause)] if cause.starts_with("E2E H3 connection: ")
                    ) =>
                {
                    Ok(())
                }
                Err(error) => Err(format!("{name}: {error:?}")),
                Ok(_) => Err(format!("{name}: missing connection failure")),
            },
        )?;
        Ok(errors.take())
    }

    pub fn late_data(mut self, body_max: usize, stop: bool) -> result::Result<Proof<'a>, String> {
        use crate::common::h3::native::Native;
        use dope::core::driver::settings::claim::Claim;
        use dope::core::driver::settings::{Buffers, Datagram, Routes, Schedule};
        use dope::core::io::datagram::payload::Len;
        use dope_test::harness::peer::udp::Socket;
        let bind = SocketAddr::from(([127, 0, 0, 1], 0));
        let identity =
            Identity::from_seed(&[0x71; 32]).map_err(|error| format!("identity: {error:?}"))?;
        let mut tls_cli = Identity::client(identity.public_key())
            .map_err(|error| format!("client TLS: {error:?}"))?;
        let mut tls = identity
            .server()
            .map_err(|error| format!("server TLS: {error:?}"))?;
        tls.alpn_protocols = vec![b"h3".to_vec()];
        tls_cli.alpn_protocols = vec![b"h3".to_vec()];
        let auth = Authority::try_new((tls_cli, bind.ip()))
            .map_err(|error| format!("authority: {error:?}"))?;
        let endpoint = config::Config {
            max_conns: 1,
            outgoing_capacity: 8,
            outgoing_bytes_capacity: 16_384,
            packet_buffer_slots: 8,
            packet_buffer_bytes: 2048,
            cid_rotation: cid::Rotation::disabled(),
            opening_lifetime: None,
        };
        let options = Network::limits(2, endpoint.outgoing_capacity, None)
            .map_err(|error| format!("stream limits: {error:?}"))?;
        let params = options.params().clone();
        let client = client::Plan::<DIALER>::new(bind, endpoint)
            .map_err(|error| format!("client plan: {error:?}"))?;
        let mut config = server::Config {
            max_request_body_bytes: body_max,
            ..server::Config::default()
        };
        config.protocol.streams.capacity = 1;
        let server = startup::Plan::<LISTENER>::try_new(bind, tls, options, endpoint, config)
            .map_err(|error| format!("server plan: {error:?}"))?;
        let forward = Socket::bind(bind).map_err(|error| format!("forward socket: {error:?}"))?;
        forward.nonblock(true);
        let reverse = Socket::bind(bind).map_err(|error| format!("reverse socket: {error:?}"))?;
        reverse.nonblock(true);
        let relay = forward
            .local_addr()
            .map_err(|error| format!("forward address: {error:?}"))?;
        let config = Needs::from_tree(&(client.as_ref(), &server))
            .map_err(|error| format!("claims: {error:?}"))?
            .include(Claim::new(Routes::EMPTY).schedule(Schedule::fixed::<1, 1>()))
            .map_err(|error| format!("task claims: {error:?}"))?
            .apply_to(config::Config::driver(Datagram::new(
                Buffers::try_from(128_u32)
                    .map_err(|error| format!("receive buffers: {error:?}"))?,
                Len::fixed::<2048>(),
            )))
            .map_err(|error| format!("driver config: {error:?}"))?;
        let proof = Proof::new(
            mem::take(&mut self.requests),
            Instant::now() + Duration::from_secs(5),
            None,
        );
        let storage = proof.storage();
        let proof = Rc::new(Shared::new(proof));
        let mut reclaim = reclaim::Reports::new(config, Endpoint::ROUTES);
        let mut place = Default::default();
        let session = ()
            .try_build(config, &mut place)
            .map_err(|error| format!("native lifecycle: {:?}", error.kind()))?
            .run(
                storage,
                (),
                |(), storage, core, (srv_mem, cli_mem): &mut (_, _), root| {
                    let (listen, connect) = routes(root);
                    region::Token::scope(|token| {
                        let runtime = {
                            let driver = core.driver();
                            let seed = hash::Seed::new(driver.driver_ref().random_seed());
                            let observer = Observed::new(Probe(
                                Rc::clone(&proof),
                                |cause: &dyn fmt::Debug| {
                                    proof.fail(Failure::Scenario(format!("H3: {cause:?}")))
                                },
                            ));
                            let startup::Plan { endpoint, config } = server;
                            let binding = endpoint.binding(driver.driver_ref());
                            let socket = endpoint
                                .prepare::<server::Handler<'_, _, _>>(driver, listen, srv_mem)
                                .map_err(startup::BindError::Endpoint)
                                .map_err(Error::Bind)?;
                            let router = SrvApp::try_h3::<LISTENER>(
                                token,
                                storage.pinned().get_ref(),
                                sark_fiber::Config::new(1),
                                binding,
                            )
                            .map_err(startup::BindError::Application)
                            .map_err(Error::Bind)?;
                            let handler = server::Handler::new(
                                router,
                                config,
                                observer,
                                Disabled,
                                control::Disabled,
                                seed.clone(),
                            );
                            let server = endpoint::Endpoint::new(
                                socket,
                                handler,
                                endpoint::Run::new(server::Tasks::new()),
                            );
                            let client = client
                                .bind(
                                    Client::new(seed, Rc::clone(&proof)),
                                    driver,
                                    connect,
                                    cli_mem,
                                )
                                .map_err(Error::Dialer)?;
                            Native {
                                relay: [
                                    (forward, client.local_addr()),
                                    (reverse, server.local_addr()),
                                ],
                                client,
                                server,
                                connect: Some((relay, auth, params)),
                                proof: Rc::clone(&proof),
                                phase: 0,
                                stop_before_fin: stop,
                                delivered: false,
                            }
                        };
                        Ok(PROPAGATE.run(core, runtime, GUARD, |app| {
                            let result = proof.failures.try_wait(app);
                            assert!(
                                app.inspect().get_ref().delivered,
                                "late DATA queued before STOP and input termination consumed",
                            );
                            result
                        }))
                    })
                },
                &mut reclaim,
            )
            .map_err(|error| format!("native lifecycle: {:?}", error.cause()))?
            .map_err(|error: Error<'_>| format!("native application: {error:?}"))?;
        finished(&session).map_err(|error| format!("native application: {error:?}"))?;
        Endpoint::reclaimed(
            reclaim
                .events()
                .map_err(|error| format!("native reclaim: {error:?}"))?,
        )
        .map_err(|error| format!("endpoint retirement: {error:?}"))?;
        let proof = Rc::into_inner(proof)
            .ok_or("released fixture still borrowed")?
            .into_inner();
        proof
            .responses()
            .map_err(|error| format!("status, body and input completion: {error:?}"))?;
        Ok(proof)
    }

    pub fn routed(self) -> result::Result<Option<datagram::Error>, String> {
        let mut group = None;
        self.try_run_with(
            |(address, port), tls, options, endpoint| {
                drop(port);
                let binding = group
                    .insert(
                        routing::Group::bind(
                            address,
                            routing::Count::MIN,
                            routing::Spread::new([0x5c; 32]),
                        )
                        .map_err(Error::Group)?,
                    )
                    .split()
                    .next()
                    .ok_or(Error::Verification(Verification::NoBinding))?;
                let plan = Plan::new(binding, tls, options, endpoint).map_err(Error::Endpoint)?;
                Ok((plan, ()))
            },
            Disabled,
            control::Disabled,
            |_| {},
            |probe| Ok(Observed::new(probe)),
            |outcome| match outcome {
                Err(Error::Group(error @ datagram::Error::Unsupported { .. })) => Ok(Some(error)),
                outcome => outcome
                    .map(|_| None)
                    .map_err(|error| format!("routed native result: {error:?}")),
            },
        )
    }
    pub fn echoes(
        name: &'a str,
        bulk: &'a [u8],
        copies: usize,
        chunk: Option<num::NonZero<usize>>,
    ) -> Self {
        let mut first = Spec::echo(b"abc");
        first.data.split = chunk.is_none().then_some(1);
        first.data.chunk_size = chunk;
        let count = copies + 2 + usize::from(!bulk.is_empty());
        let mut requests = Vec::with_capacity(count);
        requests.push(first);
        requests.extend(repeat_n(Spec::echo(b"dq"), copies));
        if !bulk.is_empty() {
            requests.push(Spec::echo(bulk));
        }
        let tail = if chunk.is_some() {
            &b"follow-up"[..]
        } else {
            &b"tail"[..]
        };
        requests.push(Spec::echo(tail));

        Self::new(name, requests).tasks(count).linked(count)
    }
    pub fn new(name: &'a str, requests: impl Into<Vec<Spec<'a>>>) -> Self {
        Self {
            name,
            requests: requests.into(),
            protocol: options::Config::default(),
            send: None,
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        }
    }

    fn try_prepare<'g, Q: routing::LocalRoute, P>(
        self,
        make: impl FnOnce((SocketAddr, UdpSocket), ServerConfig, Options, Config) -> Planned<'g, Q, P>,
    ) -> Result<'g, RunPlan<'g, 'a, Q, P>> {
        if self.requests.is_empty() {
            return Err(Error::Verification(Verification::NoRequests));
        }
        let limit = self
            .requests
            .iter()
            .filter(|request| matches!(request.dispatch, Dispatch::Established | Dispatch::Initial))
            .find_map(|request| {
                (request.expect.error == Some(ErrorCode::ExcessiveLoad))
                    .then_some(request.data.bytes.len())
            });
        let slots = self
            .requests
            .len()
            .checked_mul(8)
            .ok_or(Error::Overflow(
                Metric::RequestSlots,
                self.requests.len(),
                8,
            ))?
            .max(64);
        let endpoint = Config {
            max_conns: 1,
            cid_rotation: cid::Rotation::disabled(),
            opening_lifetime: None,
            outgoing_capacity: slots,
            outgoing_bytes_capacity: slots
                .checked_mul(4096)
                .ok_or(Error::Overflow(Metric::OutgoingBytes, slots, 4096))?
                .max(1 << 20),
            packet_buffer_slots: u32::try_from(slots).map_err(Error::Index)?,
            packet_buffer_bytes: 2048,
        };
        let bind = SocketAddr::from(([127, 0, 0, 1], 0));
        let port = UdpSocket::bind(bind).map_err(Error::Reserve)?;
        let address = port.local_addr().map_err(Error::Reserve)?;
        let identity = Identity::from_seed(&[0x71; 32]).map_err(Error::Tls)?;
        let mut client = Identity::client(identity.public_key()).map_err(Error::Tls)?;
        client.alpn_protocols = vec![b"h3".to_vec()];
        let policy =
            Authority::try_new((client, address.ip())).map_err(|error| Error::Tls(error.into()))?;
        let credited = self
            .requests
            .iter()
            .filter(|request| request.dispatch != Dispatch::AfterResponse)
            .count();
        let streams = u64::try_from(credited).map_err(Error::Index)?;
        let options = Network::limits(streams, slots, self.send).map_err(Error::Config)?;
        let params = options.params().clone();
        let mut proof = Proof::new(
            self.requests,
            Instant::now() + Duration::from_secs(10),
            self.cancellation,
        );
        proof.network.connect.push(Connect {
            slot: 0,
            peer: address,
            authority: policy,
            params,
            initial_dcid: vec![0xb7; 8],
        });
        let storage = proof.storage();
        let proof = Rc::new(Shared::new(proof));
        let mut config = server::Config {
            protocol: self.protocol,
            ..server::Config::default()
        };
        if let Some(limit) = limit {
            config.max_connection_body_bytes = limit;
        }
        let mut tls = identity.server().map_err(Error::Tls)?;
        tls.alpn_protocols = vec![b"h3".to_vec()];
        let (plan, port) = make((address, port), tls, options, endpoint)?;
        let plan = startup::Plan::try_from(plan, config).map_err(Error::Application)?;
        let client = client::Plan::new(bind, endpoint).map_err(Error::Client)?;
        Ok(RunPlan {
            plan,
            storage,
            proof,
            client,
            reservation: port,
            task_capacity: self.task_capacity.try_into().map_err(Error::Capacity)?,
        })
    }

    pub fn try_run_with<'g, Q: routing::LocalRoute, P, L, D, O, Out>(
        self,
        make: impl FnOnce((SocketAddr, UdpSocket), ServerConfig, Options, Config) -> Planned<'g, Q, P>,
        lifetime: L,
        policy: impl for<'d> control::Policy<'d, key::Handle<requests::Tag>>,
        diagnose: D,
        observe: impl FnOnce(Probe<'a, D>) -> result::Result<O, Failure>,
        done: impl for<'error> FnOnce(Result<'error, Proof<'a>>) -> Out,
    ) -> Out
    where
        L: for<'d> rotation::Policy<'d>,
        D: Fn(&dyn fmt::Debug),
        O: for<'d> server::Mode<'d, LISTENER> + failure::Packet,
    {
        let observed = <O as life::Mode<id::Handle<id::Driver<'a>, LISTENER>, Id>>::ENABLED;
        let linked = self.linked;
        let ahead = self.must_finish_before_last;
        let topology = match self.try_prepare(make) {
            Ok(prepared) => prepared,
            Err(error) => return done(Err(error)),
        };
        let layout = match Needs::from_tree(&topology)
            .and_then(|needs| needs.resolve::<timing::Balanced>())
        {
            Ok(layout) => layout,
            Err(error) => return done(Err(Error::Claims(error))),
        };
        let mut reclaim = reclaim::Reports::<_>::new(layout, Endpoint::ROUTES);
        let mut place = Default::default();
        let run = match ().try_build(layout, &mut place) {
            Ok(run) => run,
            Err(error) => return done(Err(Error::Create(error.kind()))),
        };
        let outcome = run.run(
            topology.storage,
            topology.proof,
            |active, storage, core, (srv_mem, cli_mem): &mut (_, _), root| {
                let (listen, connect) = routes(root);
                let session = region::Token::scope(|token| {
                    drop(topology.reservation);
                    let runtime = {
                        let driver = core.driver();
                        let seed = hash::Seed::new(driver.driver_ref().random_seed());
                        let deadline = driver
                            .driver_ref()
                            .clock()
                            .deadline_at(active.read().map_err(Error::Proof)?.network.deadline);
                        let observer =
                            observe(Probe(Rc::clone(&active), diagnose)).map_err(Error::Proof)?;
                        let startup::Plan { endpoint, config } = topology.plan;
                        let binding = endpoint.binding(driver.driver_ref());
                        let socket = endpoint
                            .prepare::<server::Handler<'_, _, O, L, _>>(driver, listen, srv_mem)
                            .map_err(startup::BindError::Endpoint)
                            .map_err(Error::Bind)?;
                        let router = SrvApp::try_h3::<LISTENER>(
                            token,
                            storage.pinned().get_ref(),
                            sark_fiber::Config::new(topology.task_capacity.count().get()),
                            binding,
                        )
                        .map_err(startup::BindError::Application)
                        .map_err(Error::Bind)?;
                        let handler = server::Handler::new(
                            router,
                            config,
                            observer,
                            lifetime,
                            policy,
                            seed.clone(),
                        );
                        let server = endpoint::Endpoint::new(
                            socket,
                            handler,
                            endpoint::Run::new(server::Tasks::new()),
                        );
                        let client = topology
                            .client
                            .bind(
                                Client::new(seed, Rc::clone(&active)),
                                driver,
                                connect,
                                cli_mem,
                            )
                            .map_err(Error::Dialer)?;
                        AsyncRuntime {
                            server,
                            client,
                            deadline,
                        }
                    };
                    Ok(PROPAGATE.run(core, runtime, GUARD, |app| active.failures.try_wait(app)))
                });
                (active, session)
            },
            &mut reclaim,
        );
        let (proof, session) = match outcome {
            Ok((proof, Ok(session))) => (proof, session),
            Ok((_, Err(error))) => return done(Err(error)),
            Err(error) => {
                return done(Err(Error::Enter {
                    cause: error.failure(),
                    output: &error.output().1,
                }));
            }
        };
        if let Err(error) = finished(&session) {
            return done(Err(error));
        }
        let events = match reclaim.events() {
            Ok(events) => events,
            Err(error) => return done(Err(Error::Reclaim(error))),
        };
        if let Err(error) = Endpoint::reclaimed(events) {
            return done(Err(error));
        }
        let Some(proof) = Rc::into_inner(proof) else {
            return done(Err(Error::Verification(Verification::RetainedScenario)));
        };
        let proof = proof.into_inner();
        match proof.verify(linked, ahead, observed) {
            Ok(()) => done(Ok(proof)),
            Err(error) => done(Err(error)),
        }
    }
}

#[derive(Debug)]
pub enum ConfigError {
    Params(param::Error),
    Options(Invalid),
}
