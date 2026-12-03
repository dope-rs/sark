use dope::core::dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed};
use std::{
    convert::Infallible,
    fmt, io, mem,
    net::{SocketAddr, UdpSocket},
    num,
    rc::Rc,
    result,
    time::{Duration, Instant},
};

use dope::core::Errno;
use dope::core::driver::route::{KeyTag, Tag};
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::{demands, errors};
use dope::core::driver::{life::domain, settings};
use dope::core::executor::{
    self, Build as _,
    session::{self, Session},
    task::storage::fixed::schedule::queue,
};

use dope::core::io::datagram;
use dope::manifold::timing;
use dope_quic::{
    conn::{
        id,
        life::{
            options::{Options, builder},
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
use dope_test::{fibers, harness::GUARD, reclaim};
use o3::base::cell::region;
use sark_core::life;
use sark_h3::{
    conn::options,
    frame,
    manifold::server::{self, deadline, failure, rotation, startup},
};
use sark_http::payload::compress::dynamic::hash;

use crate::common::h3::{
    Client,
    apps::{SrvApp, StoragePlan},
    probe::Probe,
    proof::{
        Cancellation, Connect, DIALER, Dispatch, Failure, LISTENER, Metric, Proof, Shared,
        ledger::Verification, request::Spec,
    },
    runtime::{AsyncRuntime, RunPlan},
};

type Result<'a, T> = result::Result<T, Error<'a>>;
type Planned<'g, Q, P> = Result<'g, (Plan<'g, LISTENER, receive::Retained, Q>, P)>;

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
    Session(session::Error<result::Result<(), fibers::Run>>),
    Run(fibers::Run),
    Create(executor::Kind<'a>),
    Enter {
        cause: domain::Cause<&'a Infallible>,
        output: Option<&'a Result<'a, ()>>,
    },
    Reclaim(&'a reclaim::Error),
    Reclaimed(&'a [crate::common::Reported]),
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
    pub expected_bodies: Vec<Option<&'a [u8]>>,
    pub task_capacity: usize,
    pub cancellation: Option<Cancellation>,
    pub must_finish_before_last: Option<usize>,
    pub linked: usize,
}

impl<'a> Scenario<'a> {
    pub fn plain<'g>(
        (address, port): (SocketAddr, UdpSocket),
        tls: ServerConfig,
        options: Options,
        endpoint: Config,
    ) -> Planned<'g, routing::Plain, UdpSocket> {
        let plan = Plan::new(address, tls, options, endpoint).map_err(Error::Endpoint)?;
        Ok((plan, port))
    }

    pub fn new(name: &'a str, requests: Vec<Spec<'a>>, bodies: Vec<Option<&'a [u8]>>) -> Self {
        Self {
            name,
            requests,
            expected_bodies: bodies,
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        }
    }

    pub(crate) fn try_prepare<'s, 'g: 's, Q: routing::LocalRoute, P>(
        &'s mut self,
        protocol: options::Config,
        send: Option<num::NonZero<usize>>,
        make: impl FnOnce((SocketAddr, UdpSocket), ServerConfig, Options, Config) -> Planned<'g, Q, P>,
    ) -> Result<
        's,
        (
            settings::Config,
            StoragePlan,
            RunPlan<'g, 'a, Q, P>,
            Rc<Shared<'a>>,
        ),
    > {
        use dope_quic::config;

        if self.requests.is_empty() {
            return Err(Error::Verification(Verification::NoRequests));
        }
        if self.requests.len() != self.expected_bodies.len() {
            return Err(Error::Verification(Verification::Count {
                property: Metric::Oracles,
                actual: self.requests.len(),
                expected: self.expected_bodies.len(),
            }));
        }
        let limit = self
            .requests
            .iter()
            .filter(|request| matches!(request.dispatch, Dispatch::Established | Dispatch::Initial))
            .find_map(|request| {
                (request.expect.error == Some(frame::ErrorCode::ExcessiveLoad))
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
        let identity = config::raw::Identity::from_seed(&[0x71; 32]).map_err(Error::Tls)?;
        let mut client =
            config::raw::Identity::client(identity.public_key()).map_err(Error::Tls)?;
        client.alpn_protocols = vec![b"h3".to_vec()];
        let policy = Authority::try_new(client, address.ip().into())
            .map_err(|error| Error::Tls(error.into()))?;
        let streams = u64::try_from(self.requests.len()).map_err(Error::Index)?;
        let options = config_with_streams(streams, send).map_err(Error::Config)?;
        let params = options.params().clone();
        let mut proof = Proof::new(
            mem::take(&mut self.requests),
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
        let drops = Rc::clone(&proof.cancel.dropped);
        let errors = Rc::clone(&proof.network.failures);
        let stream = Rc::clone(&proof.stream);
        let proof = Rc::new(Shared::new(proof));
        let mut config = server::Config {
            protocol,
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
        let shared = Rc::clone(&proof);
        let topology = RunPlan {
            plan,
            proof: shared,
            client,
            reservation: port,
            task_capacity: self.task_capacity.try_into().map_err(Error::Capacity)?,
        };
        let storage = StoragePlan {
            cancel_dropped: drops,
            errors,
            stream,
        };
        let layout = Needs::from_tree(&topology)
            .and_then(|needs| needs.resolve::<timing::Balanced>())
            .map_err(Error::Claims)?;
        Ok((layout, storage, topology, proof))
    }

    pub fn try_run_with<'g, Q: routing::LocalRoute, P, L, D, O, Out>(
        mut self,
        make: impl FnOnce((SocketAddr, UdpSocket), ServerConfig, Options, Config) -> Planned<'g, Q, P>,
        protocol: options::Config,
        send: Option<num::NonZero<usize>>,
        lifetime: L,
        policy: impl for<'d> deadline::Policy<'d>,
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
        let (layout, storage, topology, proof) = match self.try_prepare(protocol, send, make) {
            Ok(prepared) => prepared,
            Err(error) => return done(Err(error)),
        };
        let routes = [
            <KeyTag<LISTENER> as Tag>::ROUTE,
            <KeyTag<DIALER> as Tag>::ROUTE,
        ];
        let mut reclaim = reclaim::Reports::<_>::new(layout, routes);
        let run = match ().try_build(layout) {
            Ok(run) => run,
            Err(error) => return done(Err(Error::Create(error.kind()))),
        };
        let outcome = run.run(
            storage,
            (),
            |_, storage, core| {
                region::Token::scope(|token| {
                    let RunPlan {
                        plan,
                        proof: active,
                        client,
                        reservation: port,
                        task_capacity: capacity,
                    } = topology;
                    drop(port);
                    let runtime = {
                        let driver = core.driver();
                        let seed = hash::Seed::new(driver.driver_ref().random_seed());
                        let deadline = driver
                            .driver_ref()
                            .clock()
                            .deadline_at(active.read().map_err(Error::Proof)?.network.deadline);
                        let observer =
                            observe(Probe(Rc::clone(&active), diagnose)).map_err(Error::Proof)?;
                        let startup::Plan { endpoint, config } = plan;
                        let binding = endpoint.binding(driver.driver_ref());
                        let socket = endpoint
                            .prepare::<server::Handler<'_, _, O, L, _>>(driver)
                            .map_err(startup::BindError::Endpoint)
                            .map_err(Error::Bind)?;
                        let router = SrvApp::try_h3::<LISTENER>(
                            token,
                            storage.pinned().get_ref(),
                            sark_fiber::Config::new(capacity.count().get()),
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
                        let client = client
                            .bind(Client::new(seed, Rc::clone(&active)), driver)
                            .map_err(Error::Dialer)?;
                        AsyncRuntime {
                            server,
                            client,
                            deadline,
                        }
                    };
                    Session::run_for(core, runtime, GUARD, |app| active.failures.try_wait(app))
                        .map_err(Error::Session)?
                        .map_err(Error::Run)
                })
            },
            &mut reclaim,
        );
        let done = match outcome {
            Ok(Ok(())) => done,
            Ok(Err(error)) => return done(Err(error)),
            Err(error) => {
                let output = match &error {
                    domain::Error::Storage(cause) => match *cause {},
                    domain::Error::Close(closing) => closing.result().as_ref().ok(),
                };
                return done(Err(Error::Enter {
                    cause: error.cause(),
                    output,
                }));
            }
        };
        let events = match reclaim.events() {
            Ok(events) => events,
            Err(error) => return done(Err(Error::Reclaim(error))),
        };
        if events
            .iter()
            .filter(|event| {
                !matches!(event,
                    Reclaimed::RecvRoute { target, result: Ok(_), flow: Flow::More }
                    if routes.contains(&target.route())
                )
            })
            .count()
            != routes.len()
            || routes.iter().any(|route| {
                events
                    .iter()
                    .filter(|event| {
                        matches!(event,
                Reclaimed::RecvRoute { target, result: Err(Errno::CANCELED), flow: Flow::Last }
                if target.route() == *route)
                    })
                    .count()
                    != 1
            })
        {
            return done(Err(Error::Reclaimed(events)));
        }
        let Some(proof) = Rc::into_inner(proof) else {
            return done(Err(Error::Verification(Verification::RetainedScenario)));
        };
        let proof = proof.into_inner();
        match self.verify(&proof, observed) {
            Ok(()) => done(Ok(proof)),
            Err(error) => done(Err(error)),
        }
    }

    fn verify<'e>(&'e self, proof: &'e Proof<'a>, observed: bool) -> Result<'e, ()> {
        let errors = proof.network.failures.values.take();
        if !errors.is_empty() {
            return Err(Error::Fixture(errors));
        }
        if proof.network.rejected != 0 {
            return Err(Error::Verification(Verification::Count {
                property: Metric::RejectedPeers,
                actual: proof.network.rejected,
                expected: 0,
            }));
        }
        for (slot, expected) in self.expected_bodies.iter().enumerate() {
            match expected {
                Some(body) => {
                    if !proof.replies.status_ok[slot]
                        || !proof.replies.finished[slot]
                        || &proof.replies.bodies[slot] != body
                    {
                        return Err(Error::Response {
                            slot,
                            actual: &proof.replies.bodies[slot],
                            expected: body,
                        });
                    }
                }
                None if proof.requests[slot].expect.error.is_some()
                    || proof.requests[slot].expect.connection_closed =>
                {
                    if !proof.replies.error_ok[slot] || !proof.replies.finished[slot] {
                        return Err(Error::Verification(Verification::ResponseError));
                    }
                }
                None if self.cancellation.is_none() => {
                    return Err(Error::Verification(Verification::MissingOracle));
                }
                None => {}
            }
        }
        if let Some(slot) = self.must_finish_before_last {
            let order = &proof.replies.completion_order;
            if !order
                .iter()
                .position(|item| *item == slot)
                .is_some_and(|position| position + 1 < order.len())
            {
                return Err(Error::Verification(Verification::Fairness));
            }
        }
        if !observed {
            return if proof.trace.events.is_empty() && proof.trace.audits.is_empty() {
                Ok(())
            } else {
                Err(Error::Proof(Failure::Scenario(
                    "quiet lifecycle events".to_owned(),
                )))
            };
        }
        proof
            .trace
            .verify(
                &proof.network.endpoint,
                self.linked,
                proof
                    .requests
                    .iter()
                    .zip(&proof.replies.streams)
                    .map(|(request, stream)| (*stream, request.expect.input_finished)),
            )
            .map_err(Error::Verification)?;
        Ok(())
    }
}

#[derive(Debug)]
pub enum ConfigError {
    Params(param::Error),
    Options(builder::Invalid),
}

pub(crate) fn config_with_streams(
    streams: u64,
    send: Option<num::NonZero<usize>>,
) -> result::Result<Options, ConfigError> {
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1 << 20)
        .local_bidi(1 << 20)
        .remote_bidi(1 << 20)
        .stream_uni(1 << 20)
        .bidi_count(streams)
        .uni_count(8)
        .try_build()
        .map_err(ConfigError::Params)?;
    let options = Options::builder().params(params);
    let options = match send {
        Some(limit) => options.send_bytes(limit.get()),
        None => options,
    };
    options.try_build().map_err(ConfigError::Options)
}
