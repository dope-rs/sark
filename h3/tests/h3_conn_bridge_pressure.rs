use sark_h3::conn::Error;
use sark_http::field::metadata::block;
use sark_http::literal;

use crate::common::{conn::bridge::Pair, field::entry};

pub mod common;

use dope_quic::conn::life::options::{Config, Options};

use std::time::{Duration, Instant};

use sark_core::{manifold::stream::Boundary, route::fault::Full};
use sark_h3::{
    conn::{event::Event, io::Step, options},
    link::Flush,
    manifold::Session,
};

#[test]
fn commits_admitted_stream() {
    use crate::common::{field::REQUEST, message::capacity::Capacity as _};

    let mut config = options::Config::single();
    config.streams.capacity = 2;
    let mut session = Session::<_, block::Response>::with_config(config).expect("client");
    let mut pair = Pair::try_new().expect("QUIC pair");
    pair.client.access(|mut scope| {
        let first = session.egress().open_scope(&mut scope).expect("first");
        let refused = session.egress().open_scope(&mut scope).expect("second");
        let next = session.egress().open_scope(&mut scope).expect("third");
        session
            .send()
            .bind(first)
            .expect("first owner")
            .headers(REQUEST, Boundary::End)
            .expect("first request fills the regular queue");
        assert!(matches!(
            session
                .send()
                .bind(refused)
                .expect("second owner")
                .headers(REQUEST, Boundary::End),
            Err(Error::QueueRegular(Full {
                used: 1,
                added: 1,
                limit: 1,
            }))
        ));
        assert!(matches!(
            session.egress().flush_scope(&mut scope),
            Ok(Flush::Drained)
        ));
        session
            .send()
            .bind(next)
            .expect("third owner")
            .headers(REQUEST, Boundary::End)
            .expect("refused headers left the second receive slot vacant");
        assert!(matches!(
            session
                .send()
                .bind(refused)
                .expect("second owner")
                .headers(REQUEST, Boundary::End),
            Err(Error::StreamCapacity {
                stream_id,
                active: 2,
                capacity: 2,
            }) if stream_id == refused.stream_id().get()
        ));
    });
}

#[test]
fn settle_honors_quantum() {
    for (limit, flush, staged) in [(192, Flush::Blocked, 1), (195, Flush::Drained, 0)] {
        let mut options = Config::from(Pair::try_config().expect("QUIC options"));
        options.streams.max_send_bytes = limit;
        let options = Options::try_from(options).expect("write budget");
        let Pair {
            client: mut quic, ..
        } = Pair::try_with(Pair::try_config().expect("QUIC options"), options).expect("QUIC pair");
        let mut session = Session::<_, block::Response>::new().expect("H3 session");
        quic.access(|mut scope| {
            let target = session
                .egress()
                .open_scope(&mut scope)
                .expect("request stream");
            let id = target.stream_id();
            {
                let mut stream = session.send().bind(target).expect("request owner");
                for _ in 0..65 {
                    stream
                        .owned(vec![1], Boundary::More)
                        .expect("staged output");
                }
            }
            assert!(matches!(
                session.egress().flush_scope(&mut scope),
                Ok(Flush::Pending)
            ));
            let held = session.h3().retained(id).expect("pending ownership");
            assert_eq!((held.logical, held.resident, held.owners), (33, 33, 33));
            assert!(
                session
                    .egress()
                    .settle_scope(&mut scope)
                    .expect("settled output")
                    == flush
            );
            let held = session.h3().retained(id).expect("remaining ownership");
            assert_eq!(
                (held.logical, held.resident, held.owners),
                (staged, staged, staged)
            );
            assert_eq!(session.h3().wire_len(), 3 * staged);
        });
    }
}

#[test]
fn ack_wakes_retry() {
    const DATA_WIRE_BYTES: usize = 10;

    let mut opts = Config::from(Pair::try_config().expect("bridge options"));
    opts.streams.max_send_bytes = DATA_WIRE_BYTES;
    opts.streams.max_send_resident = 64;
    opts.streams.send_segments = 4;
    let opts = Options::try_from(opts).expect("bridge backpressure stream limits");
    let Pair {
        mut server,
        mut client,
        mut space,
    } = Pair::try_with(opts, Pair::try_config().expect("bridge options"))
        .expect("QUIC bridge fixture");
    let mut h3 = Session::<_, block::Plan>::with_config(options::Config {
        ingress: options::Ingress {
            field_section_bytes: 16_383,
            ..options::Ingress::default()
        },
        egress: options::Egress {
            wire_bytes: DATA_WIRE_BYTES + 1,
            ..options::Egress::default()
        },
        ..options::Config::default()
    })
    .expect("fixed bridge scenario must create a server session");
    let mut peer = Session::<_, block::Response>::new()
        .expect("fixed bridge scenario must create a client session");

    server
        .access(|mut scope| h3.egress().start_scope(&mut scope))
        .expect("server control stream must be admissible");
    client
        .access(|mut scope| peer.egress().start_scope(&mut scope))
        .expect("client control stream must be admissible");
    let set_at = Instant::now() + Duration::from_secs(1);
    Pair::try_send(&mut space, &mut client, &mut server, set_at).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    Pair::try_send(&mut space, &mut server, &mut client, set_at).expect("QUIC bridge transfer");
    Pair::try_receive(&mut peer, &mut client).expect("HTTP/3 bridge ingress");
    let set_ack = client.view().send_at(set_at + Duration::from_millis(1));
    Pair::try_send(&mut space, &mut client, &mut server, set_ack).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    assert_eq!(server.view().send().charge().wire_bytes, 0);
    assert_eq!(
        server.view().send().cached(),
        0,
        "H3 ownership-transfer output must never enter QUIC's copy cache",
    );

    server.access(|mut scope| {
        let settings = h3
            .ingress()
            .consume(&mut scope, |event| matches!(event, Event::Settings(_)))
            .expect("server SETTINGS");
        assert!(matches!(settings, Step::Item(true)));
    });
    client.access(|mut scope| {
        let settings = peer
            .ingress()
            .consume(&mut scope, |event| matches!(event, Event::Settings(_)))
            .expect("client SETTINGS");
        assert!(matches!(settings, Step::Item(true)));
    });

    let target = client
        .access(|mut scope| peer.egress().open_scope(&mut scope))
        .expect("request stream must be admissible");
    let request = target.stream_id();
    let mut target = peer
        .send()
        .bind(target)
        .expect("request target must belong to its H3 connection");
    let charge = target
        .headers(
            [
                literal!(entry(b":method", b"GET")),
                literal!(entry(b":scheme", b"https")),
                literal!(entry(b":authority", b"example.test")),
                literal!(entry(b":path", b"/backpressure")),
            ],
            Boundary::End,
        )
        .expect("request headers must be encodable");
    assert!(
        peer.h3()
            .retained(request)
            .expect("original retained charge")
            == charge
    );
    assert!(
        matches!(
            client.access(|mut scope| peer.egress().flush_scope(&mut scope)),
            Ok(Flush::Drained)
        ),
        "request headers must flush"
    );
    let req_at = set_ack + Duration::from_millis(1);
    Pair::try_send(&mut space, &mut client, &mut server, req_at).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    server.access(|mut scope| {
        let headers = h3
            .ingress()
            .consume(&mut scope, |event| {
                matches!(event, Event::Headers { message, .. }
                if message.stream_id() == request && matches!(message.boundary(), Boundary::End))
            })
            .expect("request headers");
        assert!(matches!(headers, Step::Item(true)));
        assert!(matches!(
            h3.ingress()
                .consume(&mut scope, |_| ())
                .expect("server events"),
            Step::Idle
        ));
    });

    let charge = h3
        .send()
        .headers(
            request,
            [literal!(entry(b":status", b"200"))],
            Boundary::More,
        )
        .expect("response headers must be encodable");
    assert!(h3.h3().retained(request).expect("original retained charge") == charge);
    assert!(
        matches!(
            server.access(|mut scope| h3.egress().flush_scope(&mut scope)),
            Ok(Flush::Drained)
        ),
        "response headers must flush"
    );
    let head_at = req_at + Duration::from_millis(1);
    Pair::try_send(&mut space, &mut server, &mut client, head_at).expect("QUIC bridge transfer");
    Pair::try_receive(&mut peer, &mut client).expect("HTTP/3 bridge ingress");
    let head_ack = client.view().send_at(head_at + Duration::from_millis(1));
    Pair::try_send(&mut space, &mut client, &mut server, head_ack).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    assert_eq!(server.view().send().charge().wire_bytes, 0);
    assert_eq!(server.view().send().cached(), 0);
    client.access(|mut scope| {
        let headers = peer.ingress().consume(&mut scope, |event| {
            matches!(event, Event::Headers { message, .. } if message.stream_id() == request)
        }).expect("response headers");
        assert!(matches!(headers, Step::Item(true)));
    });

    h3.send()
        .owned(request, vec![1; 8], Boundary::More)
        .expect("first response segment must be admissible");
    assert!(
        matches!(
            server.access(|mut scope| h3.egress().flush_scope(&mut scope)),
            Ok(Flush::Drained)
        ),
        "first response segment must flush"
    );
    assert_eq!(server.view().send().charge().wire_bytes, 10);
    assert_eq!(server.view().send().charge().segments, 2);

    h3.send()
        .owned(request, vec![2; 8], Boundary::More)
        .expect("second response segment must enter H3 staging");
    assert!(
        matches!(
            server.access(|mut scope| h3.egress().flush_scope(&mut scope)),
            Ok(Flush::Blocked)
        ),
        "saturated response flush must report backpressure"
    );
    assert_eq!(server.view().send().charge().wire_bytes, 10);
    assert_eq!(server.view().send().charge().segments, 2);
    assert_eq!(h3.h3().wire_len(), 10);
    assert_eq!(h3.h3().resident_len(), 8);
    let held = h3
        .h3()
        .retained(request)
        .expect("blocked response owner charge must be measurable");
    assert_eq!(held.logical, 8);
    assert_eq!(held.resident, 8);
    assert_eq!(held.owners, 1);
    assert_eq!(
        h3.send().owned(request, vec![3], Boundary::End),
        Err(Error::BudgetWire(Full {
            used: 10,
            added: 3,
            limit: DATA_WIRE_BYTES + 1,
        })),
        "the owner waiting below QUIC must remain charged to H3",
    );
    assert!(h3.h3().retained(request).expect("original retained charge") == held);

    let mut ack = head_ack;
    let flights: [(&[u8], Boundary, usize); 3] = [
        (&[1; 8], Boundary::More, 10),
        (&[2; 8], Boundary::More, 3),
        (&[3], Boundary::End, 0),
    ];
    for (turn, (expected, boundary, wire)) in flights.into_iter().enumerate() {
        let at = ack + Duration::from_millis(1);
        Pair::try_send(&mut space, &mut server, &mut client, at).expect("response transfer");
        Pair::try_receive(&mut peer, &mut client).expect("response ingress");
        client.access(|mut scope| {
            let received = peer
                .ingress()
                .consume(&mut scope, |event| {
                    matches!(event, Event::Data { message, data: Some(data) }
                    if message.stream_id() == request && message.boundary() == boundary
                        && data.into_iter().flatten().eq(expected))
                })
                .expect("response DATA");
            assert!(matches!(received, Step::Item(true)));
            if boundary == Boundary::End {
                assert!(matches!(
                    peer.ingress()
                        .consume(&mut scope, |_| ())
                        .expect("client events"),
                    Step::Idle
                ));
            }
        });

        ack = client.view().send_at(at + Duration::from_millis(1));
        Pair::try_send(&mut space, &mut client, &mut server, ack).expect("ACK transfer");
        Pair::try_receive(&mut h3, &mut server).expect("ACK ingress");
        assert_eq!(server.view().send().charge().wire_bytes, wire);
        assert_eq!(server.view().send().cached(), 0);
        assert!(
            h3.h3()
                .retained(request)
                .expect("released H3 owner")
                .is_empty()
        );

        if turn == 0 {
            assert_eq!(h3.h3().wire_len(), 0);
            assert_eq!(h3.h3().resident_len(), 0);
            server.access(|mut scope| {
                assert!(matches!(
                    h3.egress().flush_scope(&mut scope),
                    Ok(Flush::Drained)
                ));
                h3.send()
                    .owned(request, vec![3], Boundary::End)
                    .expect("the accepted retry releases its exact H3 staging charge");
                assert!(matches!(
                    h3.egress().flush_scope(&mut scope),
                    Ok(Flush::Blocked)
                ));
            });
            let tail = h3.h3().retained(request).expect("staged terminal owner");
            assert_eq!((tail.logical, tail.resident, tail.owners), (1, 1, 1));
        }
    }
    assert_eq!(server.view().send().charge().resident_bytes, 0);
    assert!(server.access(|scope| scope.registry().handle(request).is_none()));
    assert!(
        server.view().output().lifecycle.state.is_ready()
            && client.view().output().lifecycle.state.is_ready()
    );
}
