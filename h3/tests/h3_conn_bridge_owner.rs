use sark_h3::{conn::Error, stream::Mismatch};
use sark_http::field::metadata::block;
use sark_http::literal;

use crate::common::{
    conn::bridge::{Pair, Releases},
    field::entry,
};

pub mod common;

use std::time::{Duration, Instant};

use dope_quic::{
    conn::stream::{self, resident},
    wire::stream::Id,
};
use dope_test::alloc::Tracker;
use o3::buffer::pool::Pool;
use sark_core::{life::mode::Observed, manifold::stream::Boundary};
use sark_h3::{
    conn::{event::Event, io::Step, options},
    manifold,
    manifold::{Session, owners::Projection},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn settings_round_trip() {
    let Pair {
        mut server,
        mut client,
        mut space,
    } = Pair::try_new().expect("QUIC bridge fixture");
    let mut h3 = Session::<_, block::Plan>::new()
        .expect("fixed bridge scenario must create a server session");
    let mut peer = Session::<_, block::Response>::new()
        .expect("fixed bridge scenario must create a client session");

    server
        .access(|mut scope| h3.egress().start_scope(&mut scope))
        .expect("server control stream must be admissible");
    client
        .access(|mut scope| peer.egress().start_scope(&mut scope))
        .expect("client control stream must be admissible");

    let t1 = Instant::now();
    Pair::try_send(&mut space, &mut client, &mut server, t1).expect("QUIC bridge transfer");
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");
    Pair::try_send(&mut space, &mut server, &mut client, t1).expect("QUIC bridge transfer");
    Pair::try_receive(&mut peer, &mut client).expect("HTTP/3 bridge ingress");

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
    let stream = target.stream_id();
    let peer_key = target.local().key();
    let mut target = peer
        .send()
        .bind(target)
        .expect("request target must belong to its H3 connection");
    let charge = target
        .headers(
            [
                literal!(entry(b":method", b"POST")),
                literal!(entry(b":scheme", b"https")),
                literal!(entry(b":authority", b"example.test")),
                literal!(entry(b":path", b"/pkg.Service/Method")),
            ],
            Boundary::More,
        )
        .expect("request headers must be encodable");
    target
        .data(b"hello", Boundary::End)
        .expect("request body must be encodable");
    assert!(peer.h3().retained(stream).expect("original header charge") == charge);
    client
        .access(|mut scope| peer.egress().settle_scope(&mut scope))
        .expect("request output must settle");

    let t2 = Instant::now();
    Pair::try_send(&mut space, &mut client, &mut server, t2).expect("QUIC bridge transfer");
    let key = server.access(|scope| {
        scope
            .registry()
            .resident_key(stream)
            .expect("resident request stream")
    });
    Pair::try_receive(&mut h3, &mut server).expect("HTTP/3 bridge ingress");

    server.access(|mut scope| {
        let headers = h3.ingress().consume(&mut scope, |event| {
            matches!(event, Event::Headers { message, .. } if message.stream_id() == Id::ZERO)
        }).expect("request headers");
        assert!(matches!(headers, Step::Item(true)));
        let data = h3
            .ingress()
            .consume(&mut scope, |event| {
                matches!(event, Event::Data { message, data }
                if message.stream_id() == Id::ZERO
                    && matches!(message.boundary(), Boundary::End)
                    && data.iter().flat_map(IntoIterator::into_iter).flatten().copied().eq(b"hello".iter().copied()))
            })
            .expect("request body");
        assert!(matches!(data, Step::Item(true)));
        assert!(matches!(
            h3.ingress()
                .consume(&mut scope, |_| ())
                .expect("server events"),
            Step::Idle
        ));
        let handle = scope
            .registry()
            .handle_key(key)
            .expect("response resident");
        assert_eq!(handle.id(), stream);
        assert_eq!(
            handle.try_slot(&scope).expect("app binding"),
            None
        );
        assert!(matches!(
            handle.try_release(&mut scope),
            Ok(resident::Release::Vacant)
        ));
    });

    let ack_at = t2 + Duration::from_millis(30);
    Pair::try_send(&mut space, &mut server, &mut client, ack_at)
        .expect("request ACK precedes response");
    client.access(|scope| {
        assert_eq!(
            scope
                .view()
                .try_buffered(stream)
                .expect("request send identity"),
            0
        );
        assert!(scope.registry().handle_key(peer_key).is_some());
    });

    h3.send()
        .headers(stream, [literal!(entry(b":status", b"200"))], Boundary::End)
        .expect("response headers");
    server
        .access(|mut scope| h3.egress().settle_scope(&mut scope))
        .expect("response output");
    Pair::try_send(&mut space, &mut server, &mut client, ack_at).expect("response transfer");
    Pair::try_receive(&mut peer, &mut client).expect("response keeps request identity");
    client.access(|mut scope| {
        let response = peer
            .ingress()
            .consume(&mut scope, |event| {
                matches!(event, Event::Headers { message, .. }
                    if message.stream_id() == stream && message.boundary() == Boundary::End)
            })
            .expect("response completion");
        assert!(matches!(response, Step::Item(true)));
        if let Some(handle) = scope.registry().handle_key(peer_key) {
            assert!(matches!(
                handle.try_release(&mut scope),
                Ok(resident::Release::Vacant)
            ));
        }
    });
}

#[test]
fn qpack_limits() {
    for decoder in [8192, 0] {
        let Pair {
            mut server,
            mut client,
            mut space,
        } = Pair::try_new().expect("QUIC bridge fixture");
        let mut config = options::Config::default();
        config.qpack.encoder.table_bytes = 4096;
        config.qpack.decoder.table_bytes = 8192;
        let mut peer = Session::<_, block::Response>::with_config(config.clone())
            .expect("peer QPACK configuration");
        config.qpack.decoder.table_bytes = decoder;
        let mut h3 =
            Session::<_, block::Plan>::with_config(config).expect("asymmetric QPACK configuration");
        server
            .access(|mut scope| h3.egress().start_scope(&mut scope))
            .expect("server control stream");
        client
            .access(|mut scope| peer.egress().start_scope(&mut scope))
            .expect("peer control stream");
        Pair::try_send(&mut space, &mut client, &mut server, Instant::now())
            .expect("peer SETTINGS transfer");
        Pair::try_receive(&mut h3, &mut server).expect("encoder negotiates its own allocation");
    }
}

#[test]
fn foreign_target_rejected() {
    let Pair {
        client: mut first, ..
    } = Pair::try_new().expect("QUIC bridge fixture");
    let Pair {
        client: mut second, ..
    } = Pair::try_new().expect("QUIC bridge fixture");
    let mut h3 = Session::<_, block::Response>::new()
        .expect("fixed bridge scenario must create a client session");
    let mut peer = Session::<_, block::Response>::new()
        .expect("fixed bridge scenario must create a peer session");
    let target = first
        .access(|mut scope| h3.egress().open_scope(&mut scope))
        .expect("owned request stream must be admissible");

    second
        .access(|mut scope| peer.egress().start_scope(&mut scope))
        .expect("peer control stream must be admissible");
    let expected = target.origin();
    let found = second.access(|scope| scope.registry().origin());
    let old_wire = peer.h3().wire_len();
    let old_size = peer.h3().resident_len();
    assert!(matches!(
        peer.send().bind(target),
        Err(Error::Target(Mismatch::Foreign {
            expected: actual_expected,
            found: actual_found,
        })) if actual_expected == expected && actual_found == found,
    ));
    assert_eq!(peer.h3().wire_len(), old_wire);
    assert_eq!(peer.h3().resident_len(), old_size);
}

#[test]
fn target_keeps_owner() {
    let Pair {
        client: mut first, ..
    } = Pair::try_new().expect("QUIC bridge fixture");
    let mut h3 = Session::<_, block::Response>::new()
        .expect("fixed bridge scenario must create a client session");
    let target = first
        .access(|mut scope| h3.egress().open_scope(&mut scope))
        .expect("owned request stream must be admissible");
    let origin = target.origin();
    let local = target.local();

    assert!(target.stream_id() == local.id());
    first.access(|scope| {
        let owner = resident::Owner::try_new(&scope, origin)
            .expect("origin must identify its opening connection");
        owner
            .bind(&scope, local)
            .expect("original owner binds its resident stream");
    });
}

#[test]
fn foreign_flush_is_atomic() {
    let Pair {
        client: mut first, ..
    } = Pair::try_new().expect("QUIC bridge fixture");
    let Pair {
        client: mut second, ..
    } = Pair::try_new().expect("QUIC bridge fixture");
    let mut h3 = Session::<_, block::Response>::new()
        .expect("fixed bridge scenario must create a client session");
    let target = first
        .access(|mut scope| h3.egress().open_scope(&mut scope))
        .expect("owned request stream must be admissible");
    let stream = target.stream_id();
    let mut target = h3
        .send()
        .bind(target)
        .expect("request target must belong to its H3 connection");
    target
        .owned(vec![1, 2, 3], Boundary::End)
        .expect("owned request body must be admissible");
    let charge = h3
        .h3()
        .retained(stream)
        .expect("owned request body retention must be measurable");
    assert_eq!(charge.logical, 3);
    assert_eq!(charge.resident, 3);
    assert_eq!(charge.owners, 1);
    let retained = h3.h3().wire_len();
    assert!(retained > 0);

    assert!(matches!(
        second.access(|mut scope| h3.egress().flush_scope(&mut scope)),
        Err(manifold::Error::Foreign(_)),
    ));
    assert_eq!(h3.h3().wire_len(), retained);
    assert!(
        h3.h3()
            .retained(stream)
            .expect("foreign flush preserves original charge")
            == charge
    );

    first
        .access(|mut scope| h3.egress().settle_scope(&mut scope))
        .expect("owner connection must settle retained output");
    assert_eq!(h3.h3().wire_len(), 0);
    assert!(
        h3.h3()
            .retained(stream)
            .is_ok_and(|charge| charge.is_empty())
    );
}

#[test]
fn failed_flush_keeps_owner() {
    let Pair {
        client: mut quic, ..
    } = Pair::try_new().expect("QUIC bridge fixture");
    let mut h3 = Session::<_, block::Response>::new().expect("client session");
    let id = Id::new(3).expect("remote unidirectional stream");
    let pool = Pool::try_new(1, 3).expect("payload pool");
    let payload = pool
        .try_copy_mut(&[1, 2, 3])
        .expect("payload fits")
        .expect("payload slot")
        .freeze();
    h3.send()
        .shared(id, payload.into_shared(), Boundary::End)
        .expect("staged body");
    let charge = h3.h3().retained(id).expect("staged charge");
    assert_eq!(charge.owners, 1);
    let wire = h3.h3().wire_len();
    for _ in 0..2 {
        assert!(matches!(
            quic.access(|mut scope| h3.egress().flush_scope(&mut scope)),
            Err(manifold::Error::Resident(stream::resident::Error::Stream(
                stream::Error::InvalidDirection
            )))
        ));
        assert_eq!(h3.h3().wire_len(), wire);
        assert_eq!(h3.h3().resident_len(), charge.resident);
        assert_eq!(h3.h3().retained(id).expect("restored charge"), charge);
        assert_eq!(pool.available(), 0);
    }
    let origin = quic.access(|scope| scope.registry().origin());
    let mut observer = Observed::new(Releases::default());
    let _closed = Projection::new(&mut observer, origin).close(h3);
    assert!(observer.into_inner().0.is_empty());
    assert_eq!(pool.available(), 1);
}

#[test]
fn decoder_control_is_exact() {
    use dope_quic::{
        conn::life::options::{Config, Options},
        errors::Code,
    };
    use sark_h3::link::Flush;

    for discard in [false, true] {
        let mut quic = Config::from(Pair::try_config().expect("server config"));
        quic.streams.send_segments = 1;
        let Pair { mut server, .. } = Pair::try_with(
            Options::try_from(quic).expect("one send slot"),
            Pair::try_config().expect("client config"),
        )
        .expect("QUIC bridge fixture");
        let mut h3 = Session::<_, block::Plan>::with_config(options::Config {
            qpack: options::Qpack {
                decoder: options::Decode {
                    table_bytes: 256,
                    ..options::Decode::default()
                },
                ..options::Qpack::default()
            },
            ..options::Config::default()
        })
        .expect("fixed QPACK decoder configuration must be valid");

        server.access(|mut scope| {
            let control = h3
                .egress()
                .start_scope(&mut scope)
                .expect("server control stream must be admissible");
            assert_eq!(control.get(), 3);
            let decoder = Id::new(7).expect("decoder stream");
            assert!(matches!(
                h3.egress().flush_scope(&mut scope),
                Ok(Flush::Blocked)
            ));
            assert_eq!(h3.h3().wire_len(), 1);
            assert_eq!(scope.view().try_buffered(decoder), Ok(0));

            let stream = if discard { decoder } else { control };
            let handle = scope.registry().handle(stream).expect("critical owner");
            scope
                .sender()
                .try_reset(handle, Code::ZERO, &mut ())
                .expect("release or retire");
            assert!(matches!(
                h3.egress().flush_scope(&mut scope),
                Ok(Flush::Drained)
            ));
            assert_eq!(h3.h3().wire_len(), 0);
            assert_eq!(
                scope.view().try_buffered(decoder),
                Ok(usize::from(!discard))
            );
            assert_eq!(scope.view().send().charge().segments, 1);
        });
    }
}

#[test]
fn control_has_no_alloc() {
    let Pair { mut server, .. } = Pair::try_new().expect("QUIC bridge fixture");
    let mut h3 = Session::<_, block::Plan>::new()
        .expect("fixed bridge scenario must create a server session");

    let (control, allocs) =
        Tracker::count(|| server.access(|mut scope| h3.egress().start_scope(&mut scope)));

    assert_eq!(
        control
            .expect("server control stream must be admissible")
            .get(),
        3
    );
    assert_eq!(allocs, 0);
}
