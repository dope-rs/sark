pub mod common;

use std::{cell::Cell, io::Read as _, time::Duration};

use common::{
    h2::{
        events::{Log, PoolLog},
        facts::State,
        peer::Peer,
        server::{CONFIG, Request, Server},
    },
    route::keep::events::diagnose,
};
use dope::manifold::network::listener::handler;
use dope_test::harness::server::Pair;
use o3::{
    base::time::Positive,
    buffer::{hold, pool},
};
use sark_core::{
    deadline::{Phase, config},
    life::mode,
    manifold::stream::Boundary,
};
use sark_h2::{
    conn::event::Event,
    frame::numbers::{ErrorCode, Increment},
    server,
};

#[test]
fn sent_completes_drain() {
    Pair::bind()
        .expect("server")
        .check(
            |context, listener| {
                let config = server::Config {
                    max_outbound_bytes: 1,
                    ..CONFIG
                };
                Server::new(config, 8, State::try_body().expect("large response owner"))
                    .with_life(handler::Lifetime::graceful(
                        Positive::from_millis::<250>(),
                        Positive::from_secs::<10>(),
                    ))
                    .try_run(context, listener, mode::Disabled, |native| {
                        assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}")
                    })
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_settings().expect("H2 settings");
                peer.try_pause().expect("pause response window");
                let stream = Request::new(b"/unbounded")
                    .try_start(peer.client, Boundary::End)
                    .expect("request");
                peer.try_flush().expect("H2 peer flush");
                let mut goaway = false;
                let mut credited = false;
                let mut ended = false;
                let mut body = 0;
                let mut input = [0; 16 << 10];
                loop {
                    let received = peer
                        .socket
                        .read(&mut input)
                        .expect("EOF before drain timeout");
                    if received == 0 {
                        break;
                    }
                    let _ = peer
                        .client
                        .ingress()
                        .ingest(&input[..received])
                        .expect("H2 input");
                    while let Some(event) =
                        Peer::try_event(&mut *peer.client).expect("decode input")
                    {
                        match event {
                            Event::GoAway {
                                last_stream_id: last,
                                error,
                                ..
                            } => {
                                assert_eq!(last, stream);
                                assert_eq!(error, ErrorCode::NoError);
                                goaway = true;
                            }
                            Event::Head {
                                stream_id: id,
                                boundary,
                                ..
                            } => {
                                assert_eq!(id, stream);
                                assert!(matches!(boundary, Boundary::More));
                            }
                            Event::Data {
                                stream_id: id,
                                data,
                                boundary,
                            } => {
                                assert!(credited);
                                assert_eq!(id, stream);
                                for segment in data.chunks() {
                                    assert!(segment.iter().all(|byte| *byte == 0x6b));
                                    body += segment.len();
                                }
                                ended |= matches!(boundary, Boundary::End);
                            }
                            event => {
                                assert!(matches!(event, Event::SettingsAck), "unexpected H2 event",)
                            }
                        }
                    }
                    if goaway && !credited {
                        peer.try_credit(stream, Increment::new(2 << 20).expect("body credit"))
                            .expect("release response window");
                        credited = true;
                    }
                }
                assert!(goaway && ended);
                assert_eq!(body, 2 << 20);
            },
            |result| result.expect("H2 server"),
        )
        .expect("response drain runtime");
}

#[test]
fn deadline_completes_drain() {
    for (blocked, streamed) in [(false, false), (true, false), (true, true)] {
        let timer =
            config::Config::try_new(Phase::Total, Duration::from_millis(500)).expect("deadline");
        Pair::bind()
            .expect("server")
            .check(
                move |context, listener| {
                    let state = if blocked && !streamed {
                        State::try_body().expect("large response owner")
                    } else {
                        State::default()
                    };
                    let server =
                        Server::new(CONFIG, 8, state).with_life(handler::Lifetime::graceful(
                            Positive::from_millis::<250>(),
                            Positive::from_secs::<10>(),
                        ));
                    server
                        .try_run(context, listener, timer, |native| {
                            assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}")
                        })
                        .inspect(|()| {
                            if streamed {
                                assert_eq!(server.state.stream.polls.get(), 2);
                                assert_eq!(server.state.stream.drops.get(), 1);
                                assert!(!server.state.stream.moved.get());
                            }
                        })
                },
                |address| {
                    let (mut socket, mut client) =
                        Peer::try_connect(address, Duration::from_secs(3))
                            .expect("H2 peer connection");
                    let mut peer = Peer::new(&mut socket, &mut client);
                    peer.try_settings().expect("H2 settings");
                    if blocked {
                        peer.try_pause().expect("pause response window");
                    }
                    let stream = Request::new(if streamed {
                        b"/stream"
                    } else if blocked {
                        b"/unbounded"
                    } else {
                        b"/nested"
                    })
                    .try_start(
                        peer.client,
                        if blocked {
                            Boundary::End
                        } else {
                            Boundary::More
                        },
                    )
                    .expect("request");
                    peer.try_flush().expect("H2 peer flush");
                    let mut goaway = false;
                    let mut reset = false;
                    let mut commit = false;
                    let mut input = [0; 4096];
                    loop {
                        let received = peer
                            .socket
                            .read(&mut input)
                            .expect("EOF before drain timeout");
                        if received == 0 {
                            break;
                        }
                        let _ = peer
                            .client
                            .ingress()
                            .ingest(&input[..received])
                            .expect("H2 input");
                        while let Some(event) =
                            Peer::try_event(&mut *peer.client).expect("decode input")
                        {
                            match event {
                                Event::GoAway {
                                    last_stream_id: last,
                                    error,
                                    ..
                                } => {
                                    assert_eq!(last, stream);
                                    assert_eq!(error, ErrorCode::NoError);
                                    goaway = true;
                                }
                                Event::StreamReset {
                                    stream_id: id,
                                    error,
                                    ..
                                } => {
                                    assert!(goaway);
                                    assert_eq!(id, stream);
                                    assert_eq!(error, ErrorCode::Cancel);
                                    reset = true;
                                }
                                Event::Head {
                                    stream_id: id,
                                    boundary,
                                    ..
                                } => {
                                    assert!(blocked);
                                    assert_eq!(id, stream);
                                    assert!(matches!(boundary, Boundary::More));
                                    commit = true;
                                }
                                event => {
                                    assert!(
                                        matches!(event, Event::SettingsAck),
                                        "unexpected H2 event",
                                    )
                                }
                            }
                        }
                    }
                    assert!(goaway && reset);
                    assert_eq!(commit, blocked);
                },
                |result| result.expect("H2 server"),
            )
            .expect("deadline runtime");
    }
}

#[test]
fn releases_before_notify() {
    Pair::bind()
        .expect("H2 harness")
        .check(
            |context, listener| {
                {
                    let pool = pool::Pool::try_new(1, 16).expect("one response slot");
                    let body = pool
                        .try_copy(b"retained")
                        .expect("response fits")
                        .expect("free slot")
                        .into_shared();
                    let state = State::default();
                    state.body.set(Some(body));
                    let log = Cell::new(Vec::new());
                    let released = Cell::new(None);
                    Server::new(CONFIG, 1, state)
                        .try_run(
                            context,
                            listener,
                            mode::Observed::new(PoolLog {
                                log: Log(&log, diagnose),
                                pool: &pool,
                                released: &released,
                            }),
                            |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
                        )
                        .map(|()| (log.into_inner(), released.get()))
                }
                .map(|(facts, released)| {
                    assert_eq!(released, Some((hold::Charge::from_owner(8, 16), 1)));
                    let events = facts
                        .iter()
                        .filter_map(|&(kind, _)| {
                            matches!(
                                kind,
                                "response-committed"
                                    | "response-staging-released"
                                    | "terminal"
                                    | "exchange-retired"
                            )
                            .then_some(kind)
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(
                        events,
                        [
                            "response-committed",
                            "response-staging-released",
                            "terminal",
                            "exchange-retired"
                        ]
                    );
                })
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_settings().expect("H2 settings");
                peer.try_pause().expect("block response DATA");
                let stream = Request::new(b"/unbounded")
                    .try_start(peer.client, Boundary::End)
                    .expect("response stream");
                peer.try_flush().expect("request flush");
                let mut input = [0; 4096];
                loop {
                    let read = peer.socket.read(&mut input).expect("response HEADERS");
                    assert_ne!(read, 0, "response must commit before closing");
                    let _ = peer
                        .client
                        .ingress()
                        .ingest(&input[..read])
                        .expect("response input");
                    while let Some(event) =
                        Peer::try_event(&mut *peer.client).expect("decode input")
                    {
                        if matches!(event, Event::Head {
                            stream_id: id, boundary: Boundary::More, ..
                        } if id == stream)
                        {
                            return;
                        }
                    }
                    peer.try_flush().expect("settings acknowledgement");
                }
            },
            |result| result.expect("H2 server"),
        )
        .expect("observed H2 body retirement");
}
