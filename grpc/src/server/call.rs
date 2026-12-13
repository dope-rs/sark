use crate::Key;
use crate::{
    Code, encode, message,
    protocol::request,
    server::{
        OUTPUT, Ready,
        config::Limits,
        input::Input,
        output::{Headers, Phase},
        runtime::state,
    },
};
use o3::depot::{map::keyed::exact::phase, queue::indexed::lanes::entry};
use sark_core::manifold::{
    schedule::{self, LANES},
    stream::Boundary,
};
use sark_h2::server::response;
use std::mem;

pub enum Response<M, P> {
    Unary(M),
    Stream(P),
}

pub trait Service: Sized {
    type Message: prost::Message;
    type Stream: Iterator<Item: prost::Message>;

    fn route(head: request::Head) -> Result<Self, Code>;
    fn respond(
        &self,
        request: message::Frame<'_>,
    ) -> Result<Response<Self::Message, Self::Stream>, Code>;
}

pub trait Application<'d>: Sized {
    type Unary: encode::Payload;
    type Producer: Iterator<Item: encode::Payload>;
    type Trailers: Default + From<crate::metadata::Decoded>;

    fn route(head: request::Head) -> Result<Self, Code>;
    fn respond_call(
        &self,
        request: message::Frame<'d>,
        trailers: &mut Self::Trailers,
    ) -> Result<Response<Self::Unary, Self::Producer>, Code>;
}

impl<'d, S: Service> Application<'d> for S {
    type Unary = encode::Protobuf<S::Message>;
    type Producer = encode::Protobuf<S::Stream>;
    type Trailers = ();

    fn route(head: request::Head) -> Result<Self, Code> {
        S::route(head)
    }

    fn respond_call(
        &self,
        request: message::Frame<'d>,
        (): &mut (),
    ) -> Result<Response<Self::Unary, Self::Producer>, Code> {
        Ok(match self.respond(request)? {
            Response::Unary(value) => Response::Unary(encode::Protobuf(value)),
            Response::Stream(stream) => Response::Stream(encode::Protobuf(stream)),
        })
    }
}

#[repr(u8)]
pub(in crate::server) enum State<'d, G: Application<'d>> {
    Input {
        route: G,
        input: Input<'d, G::Trailers>,
    },
    Unary {
        pending: response::Pending<'d>,
        phase: Phase,
    },
    Stream {
        producer: G::Producer,
        item: Option<<G::Producer as Iterator>::Item>,
        pending: response::Pending<'d>,
        phase: Phase,
    },
    Status {
        code: Code,
        phase: Headers,
    },
}

impl<'d, G: Application<'d>> State<'d, G> {
    pub(in crate::server) fn begin(
        vacant: entry::raw::Slot<'_, Key, Self, LANES, phase::Vacant>,
        route: G,
        limit: usize,
        boundary: Boundary,
    ) {
        vacant.insert(Self::Input {
            route,
            input: Input {
                deframer: message::Deframer::new(limit),
                charge: 0,
                boundary,
                trailers: G::Trailers::default(),
            },
        });
    }

    pub(in crate::server) fn reject(
        vacant: entry::raw::Slot<'_, Key, Self, LANES, phase::Vacant>,
        code: Code,
        phase: Headers,
    ) {
        vacant
            .insert(Self::Status { code, phase })
            .move_to_back(schedule::WorkClass::Control.ready_lane());
    }

    fn install(&mut self, next: Self) -> G {
        let Self::Input { route, .. } = mem::replace(self, next) else {
            unreachable!("input")
        };
        route
    }

    pub(in crate::server) fn reply(
        &mut self,
        result: Result<Response<G::Unary, G::Producer>, Code>,
        ready: Ready<'_>,
        io: &mut state::Io<'d>,
        limits: &Limits,
    ) {
        match result {
            Ok(Response::Unary(value)) => {
                let route = self.install(Self::Unary {
                    pending: response::Pending::default(),
                    phase: Phase::Head,
                });
                let Self::Unary { pending, .. } = self else {
                    unreachable!("unary")
                };
                let encoded = io.encode::<false, true, _>(pending, &value, limits);
                drop(value);
                if let Err(code) = encoded {
                    *self = Self::Status {
                        code,
                        phase: Headers::Initial,
                    };
                }
                drop(route);
            }
            Ok(Response::Stream(producer)) => {
                let route = self.install(Self::Stream {
                    producer,
                    item: None,
                    pending: response::Pending::default(),
                    phase: Phase::Head,
                });
                ready.set(OUTPUT);
                drop(route);
            }
            Err(code) => drop(self.install(Self::Status {
                code,
                phase: Headers::Initial,
            })),
        }
    }
}
