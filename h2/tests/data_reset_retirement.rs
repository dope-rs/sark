pub mod common;

use std::ops::ControlFlow;

use common::{
    capacity::{RESPONSE_OK, RETAINED_BODY, Upload},
    protocol::{
        Session,
        conn::{Control, Controls},
        session::Frame,
    },
    retain::Release,
};
use dope_test::harness::{
    GUARD,
    peer::{Peer, TcpAcceptor},
};
use o3::buffer::{Residency as _, hold, pool::Pool, storage::Shared};
use sark_core::{
    life::mode::Observed,
    manifold::{client::io::Output, stream::Boundary},
};
use sark_h2::{
    conn::{
        Error,
        config::{Config, Settings},
        event::Event,
        machine::streams::Writer,
    },
    flow::Window,
    frame::{HEADER_LEN, numbers::ErrorCode},
};

#[test]
fn reset_suffix() {
    let (_, mut server, id) = Upload::new(Config::default())
        .try_connect()
        .expect("upload");
    server
        .egress()
        .respond(id, RESPONSE_OK, Boundary::More)
        .expect("response");
    server.consume(usize::MAX);
    let (key, _) = server.state().streams().get(id).expect("active stream");
    let credit = server.state().flow().send_window().value();
    assert_eq!(
        Writer::try_parts(
            server.egress(),
            key,
            b"one",
            &mut Shared::new(),
            0,
            Boundary::More
        ),
        Ok(ControlFlow::Continue(3))
    );
    assert_eq!(
        server.egress().try_send(id, b"two", Boundary::More),
        Ok(ControlFlow::Continue(3))
    );
    let mut body = Shared::try_copy(b"held").expect("body");
    assert_eq!(
        Writer::try_parts(server.egress(), key, &[], &mut body, 0, Boundary::More),
        Ok(ControlFlow::Continue(4))
    );

    let listener = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind");
    let peer = Peer::at(listener.local_addr().expect("address"))
        .try_read(GUARD)
        .expect("connect");
    let socket = listener.accept().expect("accept");
    socket.read_wait(Some(GUARD)).expect("read timeout");

    let mut prefix = [0; 2 * HEADER_LEN + 3];
    assert!(matches!(
        server.take_write(&mut prefix[..HEADER_LEN + 2]),
        Ok(Output::Buffered(0))
    ));
    assert!(matches!(
        server.take_write(&mut prefix),
        Ok(Output::Buffered(n)) if n == prefix.len()
    ));
    socket.write_all(&prefix).expect("DATA headers");
    let sent = socket
        .write(&server.protocol().output().0[..1])
        .expect("body");
    assert_eq!(sent, 1);
    server.consume(sent);
    let mut received = [0; 2 * HEADER_LEN + 6];
    let (start, end) = received.split_at_mut(prefix.len() + sent);
    peer.read_exact(start).expect("committed DATA");

    let reset = Control::new(id.into_u32())
        .try_reset(ErrorCode::Cancel)
        .expect("reset");
    peer.write_all(&reset).expect("peer reset");
    let mut input = [0; HEADER_LEN + 4];
    socket.read_exact(&mut input).expect("RST_STREAM");
    let _ = server.ingress().ingest(&input).expect("ingest reset");
    assert!(matches!(
        Session::new(&mut server).try_event(),
        Ok(Some(Event::StreamReset { retired: Some(write), .. })) if write.charge.logical == 4
    ));
    assert_eq!(
        server.egress().try_send(id, b"new", Boundary::More),
        Err(Error::UnknownStream(id))
    );
    assert_eq!(server.protocol().queued(), end.len());
    while server.protocol().queued() != 0 {
        let (first, second) = server.protocol().output();
        let written = socket.writev(&[first, second]).expect("DATA suffix");
        assert_ne!(written, 0);
        server.consume(written);
    }
    peer.read_exact(end).expect("remaining DATA");
    let expected = [b"one", b"two"].map(|data| {
        Frame::new(id.into_u32(), data)
            .try_data(Boundary::More)
            .expect("DATA")
    });
    assert_eq!(received.as_slice(), expected.concat());
    assert!(server.state().flow().send_window() == Window::with(credit - 6));
}

#[test]
fn reset_split() {
    let (_, mut server, id) = Upload::new(Config::default())
        .try_connect()
        .expect("upload");
    server
        .egress()
        .respond(id, RESPONSE_OK, Boundary::More)
        .expect("response");
    server.consume(usize::MAX);
    let (key, _) = server.state().streams().get(id).expect("active stream");
    let credit = server.state().flow().send_window().value();
    let pool = Pool::try_new(1, RETAINED_BODY.len()).expect("pool");
    let mut slot = pool.acquire().expect("slot");
    slot.try_append(&RETAINED_BODY).expect("body").commit();
    let mut held = slot.freeze().into_shared();
    let inline = b"head!";
    let bytes = inline.len() + held.len();
    assert_eq!(
        Writer::try_parts(server.egress(), key, inline, &mut held, 0, Boundary::More),
        Ok(ControlFlow::Continue(bytes))
    );
    assert_eq!(
        Writer::try_parts(server.egress(), key, inline, &mut held, 0, Boundary::More),
        Ok(ControlFlow::Continue(inline.len()))
    );
    let mut prefix = [0; HEADER_LEN + 5];
    let Output::Split {
        prefix_len: used,
        body,
    } = server.take_write(&mut prefix).expect("write")
    else {
        panic!("carried DATA");
    };
    assert_eq!(used, prefix.len());
    assert_eq!(&prefix[HEADER_LEN..], inline);
    Session::new(&mut server).assert_feed(Control::new(id.into_u32()).try_reset(ErrorCode::Cancel));
    assert!(matches!(
        Session::new(&mut server).try_event(),
        Ok(Some(Event::StreamReset { retired: Some(write), .. }))
            if write.stream_id == key && write.charge == hold::Charge::default()
    ));
    assert_eq!(server.protocol().queued(), 0);
    assert_eq!(
        server.state().flow().send_window().value(),
        credit - bytes as i32
    );
    assert_eq!(pool.available(), 0);
    assert_eq!(body.contiguous(), Some(RETAINED_BODY.as_slice()));
    drop(body);
    assert_eq!(pool.available(), 1);
}

#[test]
fn retires_rejected_data() {
    for expected in [ErrorCode::FlowControl, ErrorCode::Cancel] {
        let (_, mut server, id) = Upload::new(Config {
            local_settings: Settings {
                initial_window_size: 1,
                ..Settings::DEFAULT
            },
            ..Config::default()
        })
        .try_connect()
        .expect("upload");
        Controls::assert_ack(&mut server);
        server
            .egress()
            .respond(id, RESPONSE_OK, Boundary::More)
            .expect("response");
        server.consume(usize::MAX);
        let credit = server.state().flow().send_window();
        let mut bytes = Vec::with_capacity(256);
        bytes.extend_from_slice(&RETAINED_BODY);
        let body = Shared::try_from(&mut bytes).expect("body owner");
        let key = server
            .state()
            .streams()
            .get(id)
            .map(|(key, _)| key)
            .expect("active stream");
        for _ in 0..2 {
            let sent = {
                let mut retained = body.try_clone().expect("retained body");
                Writer::try_parts(server.egress(), key, &[], &mut retained, 0, Boundary::More)
                    .expect("retained body")
            };
            assert!(matches!(sent, ControlFlow::Continue(count) if count == RETAINED_BODY.len()));
        }
        let wire = if expected == ErrorCode::Cancel {
            Control::new(id.into_u32()).try_reset(expected)
        } else {
            Frame::new(id.into_u32(), &[]).try_padded(Boundary::More, 1)
        }
        .expect("reset input");
        let _ = server.ingress().ingest(&wire).expect("reset stream");
        let event = Session::new(&mut server)
            .try_event()
            .expect("decode reset")
            .expect("reset event");
        let (stream, error, retired) = match event {
            Event::StreamReset {
                stream_id: sid,
                error,
                retired: Some(retired),
                ..
            } => (sid, error, retired),
            _ => panic!("reset with retirement"),
        };
        assert_eq!(stream.id(), id);
        assert_eq!(error, expected);
        assert_eq!(
            retired.charge,
            hold::Charge::from_commit(2 * RETAINED_BODY.len(), 2 * body.resident(), 2)
        );
        assert!(server.state().flow().send_window() == credit);
        assert!(server.next_event().is_none());
    }
}

#[test]
fn releases_owner() {
    for cancel in [false, true] {
        let (_, mut server, id) = Upload::new(Config::default())
            .try_connect()
            .expect("upload");
        server
            .egress()
            .respond(id, RESPONSE_OK, Boundary::More)
            .expect("response");
        server.consume(usize::MAX);
        let credit = server.state().flow().send_window();
        let pool = Pool::try_new(1, RETAINED_BODY.len()).expect("body pool");
        let mut slot = pool.acquire().expect("body slot");
        slot.try_append(&RETAINED_BODY).expect("body fits").commit();
        let body = slot.freeze().into_shared();
        let charge = hold::Charge::from_owner(body.len(), body.resident());
        let key = server
            .state()
            .streams()
            .get(id)
            .map(|(key, _)| key)
            .expect("active stream");
        let sent = {
            let mut retained = body.try_clone().expect("retained body");
            Writer::try_parts(server.egress(), key, &[], &mut retained, 0, Boundary::More)
                .expect("retained body")
        };
        assert!(matches!(sent, ControlFlow::Continue(count) if count == RETAINED_BODY.len()));
        drop(body);

        if cancel {
            server.egress().cancel(key, ErrorCode::Cancel);
        } else {
            let mut mode = Observed::new(Release {
                pool: &pool,
                stream: id,
                charge,
                count: 0,
            });
            server.egress().clear((), &mut mode);
            assert_eq!(mode.observer().count, 1);
        }
        assert_eq!(pool.available(), 1);
        assert!(server.state().flow().send_window() == credit);
    }
}
