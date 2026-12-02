use conn::{
    event, ingress,
    ingress::{header, headers},
    outputs, registry,
};
use registry::store;
use sark_core::life::session;
use sark_http::field::metadata::{
    block,
    section::{
        rules,
        state::decode::{Final, Head},
    },
};

use crate::{
    conn,
    conn::machine::{self, decoder, ops::state},
    frame::{self, numbers},
    stream,
};

pub(in crate::conn::machine::decoder) struct Promise {
    stream_id: stream::Nonzero,
    promised: stream::Nonzero,
}

impl Promise {
    pub(in crate::conn::machine::decoder) const fn new(
        id: stream::Nonzero,
        promised: stream::Nonzero,
    ) -> Self {
        Self {
            stream_id: id,
            promised,
        }
    }

    pub(super) fn commit<'d, R, F, C, E>(
        self,
        assoc: registry::Association,
        outbound: &mut outputs::Outbound<'d>,
        state: &mut state::State<R>,
        prepared: header::Prepared<'_, 'd, F, C, E, R>,
    ) -> Result<(), conn::Error>
    where
        R: crate::Role,
        F: rules::Policy,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        E: event::Evidence,
    {
        let state::State {
            settings,
            active_streams: streams,
            stream_history: seen,
            lifecycle,
            ..
        } = state;
        let goaway = lifecycle.is_goaway();
        let state::Settings { local, peer } = settings;
        match assoc {
            registry::Association => {}
        }
        let Self {
            stream_id: stream,
            promised,
        } = self;
        let id = stream.get();
        let target = promised.get();
        let limit = match local.max_concurrent_streams {
            Some(limit) => limit as usize,
            None => usize::MAX,
        };
        let (vacant, opening) = match streams.admit(seen, promised, limit, |_, _| {
            Ok::<_, conn::Error>(store::Action::Keep(()))
        })? {
            store::Admission::Exhausted(id) => {
                prepared.discard();
                return Err(conn::Error::Admission(conn::Admission::IdentityExhausted(
                    id,
                )));
            }
            store::Admission::Active(()) | store::Admission::Past(_) => {
                prepared.discard();
                return Err(conn::Error::Protocol(conn::Protocol::Peer {
                    actual: target,
                    last: seen.last_peer_id(),
                    endpoint: crate::Endpoint::of::<R>(),
                }));
            }
            store::Admission::Full(opening) => {
                let error = match prepared.validation() {
                    header::Validation::Valid => numbers::ErrorCode::RefusedStream,
                    header::Validation::Rejected(_) => numbers::ErrorCode::ProtocolError,
                };
                prepared.discard();
                opening.commit();
                return outbound.reset(target, error);
            }
            store::Admission::Open(vacant, opening) if !goaway => (vacant, opening),
            store::Admission::Open(_, opening) => {
                prepared.discard();
                opening.commit();
                return outbound.reset(target, numbers::ErrorCode::RefusedStream);
            }
        };
        let header::Prepared {
            frame,
            event,
            head,
            validation,
        } = prepared;
        match head {
            Final::Initial(head, framing) => Self::reserve(
                vacant,
                opening,
                header::Prepared {
                    frame,
                    event,
                    head,
                    validation,
                },
                framing,
                peer,
                local,
                outbound,
                id,
                target,
            ),
            Final::Other(head, framing) => Self::reserve(
                vacant,
                opening,
                header::Prepared {
                    frame,
                    event,
                    head,
                    validation,
                },
                framing,
                peer,
                local,
                outbound,
                id,
                target,
            ),
            Final::Rejected(head) => super::refuse(
                header::Prepared {
                    frame,
                    event,
                    head,
                    validation,
                },
                opening,
                outbound,
                target,
                numbers::ErrorCode::ProtocolError,
            ),
        }
    }

    fn reserve<'d, R, F, C, E, T>(
        vacant: store::Vacant<'_>,
        opening: registry::Peer<'_, R>,
        prepared: header::Prepared<'_, 'd, F, C, E, R, Head<F, T>>,
        framing: block::Framing,
        peer: &conn::config::Settings,
        local: &conn::config::Settings,
        outbound: &mut outputs::Outbound<'d>,
        id: stream::Id,
        target: stream::Id,
    ) -> Result<(), conn::Error>
    where
        R: crate::Role,
        F: rules::Policy,
        C: session::Storage,
        E: event::Evidence,
    {
        if matches!(prepared.validation(), header::Validation::Rejected(_)) {
            return super::refuse(
                prepared,
                opening,
                outbound,
                target,
                numbers::ErrorCode::ProtocolError,
            );
        }
        let mut lifecycle = stream::Lifecycle::reserved();
        lifecycle.method = framing.method();
        let key = vacant.insert(
            lifecycle,
            peer.initial_window_size,
            local.initial_window_size,
            0,
            false,
        );
        opening.commit();
        prepared.promise(id, key);
        Ok(())
    }

    pub(in crate::conn::machine::decoder) fn handle<
        'd,
        R: crate::Role,
        F: rules::Policy,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        A: rules::Push,
        E: event::Evidence,
    >(
        self,
        decoder: &mut decoder::Decoder<'_, 'd, R, F, C, A, E>,
        chain: frame::Block,
        start: usize,
        len: usize,
        total: usize,
    ) -> Result<(), conn::Error> {
        let Self {
            stream_id: stream,
            promised,
        } = self;
        decoder
            .conn
            .state
            .admit_push()
            .map_err(|cause| conn::Error::Protocol(conn::Protocol::Push(cause)))?;
        let assoc = decoder
            .conn
            .state
            .active_streams
            .association(&decoder.conn.state.stream_history, stream)
            .map_err(|cause| conn::Error::Protocol(conn::Protocol::Association(cause)))?;
        if matches!(chain, frame::Block::End) {
            let machine::Connection {
                ingress,
                egress,
                state,
                ..
            } = &mut *decoder.conn;
            let ingress::Ingress {
                input,
                events,
                headers,
                ..
            } = &mut *ingress;
            let mut input = header::Input::Queued(input);
            let prepared = headers.prepare::<C, A, E>(
                &mut input,
                events,
                headers::Fragment {
                    start,
                    len,
                    total,
                    kind: block::Kind::PushPromise,
                },
            )?;
            Self {
                stream_id: stream,
                promised,
            }
            .commit::<R, F, C, E>(assoc, &mut egress.outbound, state, prepared)?;
            return Ok(());
        }
        let pending = headers::Pending {
            stream_id: stream,
            kind: headers::Kind::PushPromise {
                promised,
                associated: assoc,
            },
            continuations: headers::Continuation::ZERO,
        };
        let ingress = &mut decoder.conn.ingress;
        let ingress::Ingress { input, headers, .. } = ingress;
        let mut input = header::Input::Queued(input);
        headers.begin::<C, A>(
            Some(block::Kind::PushPromise),
            pending,
            &mut input,
            headers::Fragment {
                start,
                len,
                total,
                kind: block::Kind::PushPromise,
            },
        )
    }
}
