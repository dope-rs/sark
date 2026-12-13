use std::{cell::Cell, io::Read as _, time::Duration};

use crate::common::h2::{
    events::{Log, PoolLog},
    facts::State,
    peer::Peer,
    server::{CONFIG, Request, Server},
};
use dope::manifold::network::listener::handler;
use dope_test::harness::server::Pair;
use o3::{
    base::time::Positive,
    buffer::{hold, pool},
};
use sark_core::{
    life::mode,
    manifold::{
        deadline::{Phase, config},
        stream::Boundary,
    },
};
use sark_h2::{
    conn::event::Event,
    frame::numbers::{ErrorCode, Increment},
};

#[test]
fn graceful_drain() {
    for (path, sent) in [
        (b"/unbounded".as_slice(), true),
        (b"/nested", false),
        (b"/unbounded", false),
        (b"/stream", false),
    ] {
        let blocked = path != b"/nested";
        Pair::bind()
            .expect("server")
            .check(
                move |context, listener| {
                    let state = if path == b"/unbounded" {
                        State::try_body().expect("large response owner")
                    } else {
                        State::default()
                    };
                    let mut config = CONFIG;
                    if sent {
                        config.max_outbound_bytes = 1;
                    }
                    let server =
                        Server::new(config, 8, state).with_life(handler::Lifetime::graceful(
                            Positive::from_millis::<250>(),
                            Positive::from_secs::<10>(),
                        ));
                    if sent {
                        return server.try_run(context, listener, mode::Disabled(()));
                    }
                    let timer = config::Config::try_new(Phase::Total, Duration::from_millis(500))
                        .expect("deadline");
                    server.try_run(context, listener, timer).inspect(|()| {
                        if path == b"/stream" {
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
                    let stream = Request::new(path)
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
                    let mut terminal = false;
                    let mut commit = false;
                    let mut credited = false;
                    let mut body = 0;
                    let mut input = [0; 16 << 10];
                    let width = if sent { input.len() } else { 4096 };
                    loop {
                        let received = peer
                            .socket
                            .read(&mut input[..width])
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
                                } if !sent => {
                                    assert!(goaway);
                                    assert_eq!(id, stream);
                                    assert_eq!(error, ErrorCode::Cancel);
                                    terminal = true;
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
                                Event::Data {
                                    stream_id: id,
                                    data,
                                    boundary,
                                } if sent => {
                                    assert!(credited);
                                    assert_eq!(id, stream);
                                    for part in data.chunks() {
                                        assert!(part.iter().all(|byte| *byte == 0x6b));
                                        body += part.len();
                                    }
                                    terminal |= matches!(boundary, Boundary::End);
                                }
                                event => assert!(
                                    matches!(event, Event::SettingsAck),
                                    "unexpected H2 event"
                                ),
                            }
                        }
                        if sent && goaway && !credited {
                            peer.try_credit(stream, Increment::new(2 << 20).expect("body credit"))
                                .expect("credit");
                            credited = true;
                        }
                    }
                    assert!(goaway && terminal);
                    if sent {
                        assert_eq!(body, 2 << 20);
                    } else {
                        assert_eq!(commit, blocked);
                    }
                },
                |result| result.expect("H2 server"),
            )
            .expect("drain runtime");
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
                        .try_copy_mut(b"retained")
                        .expect("response fits")
                        .expect("free slot")
                        .freeze()
                        .into_shared();
                    let state = State::default();
                    state.body.set(Some(body));
                    let log = Cell::new(Vec::new());
                    let mut faults = Vec::new();
                    let released = Cell::new(None);
                    Server::new(CONFIG, 1, state)
                        .try_run(
                            context,
                            listener,
                            mode::Observed::new(PoolLog {
                                log: Log(&log, &mut faults),
                                pool: &pool,
                                released: &released,
                            }),
                        )
                        .map(|()| (log.into_inner(), released.get(), faults))
                }
                .map(|(facts, released, faults)| {
                    assert_eq!(
                        released,
                        Some((hold::Charge::from_owner(8, 16), 1)),
                        "{faults:?}"
                    );
                    let order = [
                        "response-committed",
                        "response-staging-released",
                        "terminal",
                        "exchange-retired",
                    ];
                    assert!(
                        facts
                            .into_iter()
                            .map(|(kind, _)| kind)
                            .filter(|kind| order.contains(kind))
                            .eq(order)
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
                while !matches!(peer.try_next(&mut input).expect("response HEADERS"), Event::Head {
                        stream_id: id, boundary: Boundary::More, ..
                    } if id == stream)
                {}
            },
            |result| result.expect("H2 server"),
        )
        .expect("observed H2 body retirement");
}
