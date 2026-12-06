use crate::common::capacity::POST;
use common::protocol::Session;
use sark_http::field::metadata::block::Response;
use std::ops::ControlFlow;

use sark_h2::{
    conn::{DataBlock, event::Event},
    stream::State,
};
pub mod common;

use o3::buffer::storage::Shared;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error,
        config::{Config, Settings},
        machine::{Connection, streams::Writer},
    },
    frame::numbers::Type,
};

use crate::common::capacity;

#[test]
fn rejected_data_is_atomic() {
    let mut client = Connection::<Response>::with_config(Config {
        outbound_capacity: 128,
        ..Config::default()
    })
    .expect("construct the constrained data client");
    client.transfer().drain(usize::MAX);
    let id = client
        .streams()
        .headers()
        .request(POST, Boundary::More)
        .expect("capacity fixture");
    client.transfer().drain(usize::MAX);
    for opaque in 0..7 {
        client
            .control()
            .ping([opaque; 8])
            .expect("fill data output with a ping");
    }

    let bytes = Shared::try_copy(b"x").expect("owned DATA fixture");
    let active = client.status().streams().get(id);
    let key = active.map(|(key, _)| key).expect("active stream");
    let out_len = client.queued();
    let conn_win = client.status().flow().send_window();
    let flow = active
        .map(|(_, value)| value.send_window())
        .expect("find the open request stream window");
    let state = active.map(|(_, value)| value.state());
    assert!(matches!(
        client.streams().try_parts(id, b"x", &[], Boundary::End),
        Ok(ControlFlow::Break(DataBlock::Egress))
    ));
    assert!(matches!(
        {
            let mut retained = bytes.try_clone().expect("retained DATA fixture");
            Writer::try_parts(&mut client, key, &[], &mut retained, 0, Boundary::End)
        },
        Ok(ControlFlow::Break(DataBlock::Egress))
    ));
    assert_eq!(client.queued(), out_len);
    assert!((client.status().flow().send_window()) == (conn_win));
    let active = client.status().streams().get(id);
    assert!((active.map(|(_, value)| value.send_window())) == (Some(flow)));
    assert!((active.map(|(_, value)| value.state())) == (state));

    client.transfer().drain(usize::MAX);
    assert!(matches!(
        {
            let mut retained = bytes.try_clone().expect("retained DATA fixture");
            Writer::try_parts(&mut client, key, &[], &mut retained, 0, Boundary::End)
        },
        Ok(ControlFlow::Continue(written)) if written == 1
    ));
    assert_eq!(
        client.status().flow().send_window().value(),
        conn_win.value() - 1
    );
    let active = client.status().streams().get(id);
    assert_eq!(
        active
            .map(|(_, value)| value.send_window())
            .expect("find the updated request stream window")
            .value(),
        flow.value() - 1
    );
    assert!((active.map(|(_, value)| value.state())) == (Some(State::HalfClosedLocal)));
}

#[test]
fn data_ignores_headroom() {
    let (mut client, mut server, id) = capacity::Upload::new(Config {
        recv_window_target: 65_535,
        outbound_capacity: 64,
        ..Config::default()
    })
    .try_connect()
    .expect("capacity fixture");
    for opaque in 0..3 {
        server
            .control()
            .ping([opaque; 8])
            .expect("fill unrelated server output with a ping");
    }
    let out_len = server.queued();
    assert_eq!(out_len, 51);

    assert!(matches!(client
        .streams()
        .try_send(id, b"small", Boundary::More)
        .expect("queue data that needs no window update"), ControlFlow::Continue(n) if n == 5));
    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("ingest data without consuming egress headroom");
    assert_eq!(server.queued(), out_len);
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Data { ref data, .. }) if data.chunks().flatten().eq(b"small".iter())
    ));
}

#[test]
fn end_reserves_conn_update() {
    let (mut client, mut server, id) = capacity::Upload::new(Config {
        local_settings: Settings {
            initial_window_size: 20,
            ..Settings::DEFAULT
        },
        recv_window_target: 20,
        outbound_capacity: 64,
        ..Config::default()
    })
    .try_connect()
    .expect("capacity fixture");
    for opaque in 0..3 {
        server
            .control()
            .ping([opaque; 8])
            .expect("reserve output with a ping");
    }

    assert!(matches!(client
        .streams()
        .try_send(id, &[7; 10], Boundary::End)
        .expect("queue the final data frame"), ControlFlow::Continue(n) if n == 10));
    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("ingest final data with one window update");
    assert_eq!(server.queued(), 64);
    assert_eq!(
        capacity::Wire::new(server.output().0)
            .try_count(Type::WindowUpdate)
            .expect("capacity fixture"),
        1
    );
    assert!(
        (server
            .status()
            .streams()
            .get(id)
            .map(|(_, value)| value.state()))
            == (Some(State::HalfClosedRemote))
    );
}

#[test]
fn window_batch_is_atomic() {
    let (mut client, mut server, id) = capacity::Upload::new(Config {
        local_settings: Settings {
            initial_window_size: 20,
            ..Settings::DEFAULT
        },
        recv_window_target: 20,
        outbound_capacity: 70,
        ..Config::default()
    })
    .try_connect()
    .expect("capacity fixture");
    for opaque in 0..3 {
        server
            .control()
            .ping([opaque; 8])
            .expect("reserve output with a ping");
    }
    let conn_win = server.status().flow().recv_window();
    let active = server.status().streams().get(id);
    let flow = active
        .map(|(_, value)| value.recv_window())
        .expect("find the request receive window");
    let state = active.map(|(_, value)| value.state());

    assert!(matches!(client
        .streams()
        .try_send(id, &[9; 10], Boundary::More)
        .expect("queue data that needs two window updates"), ControlFlow::Continue(n) if n == 10));
    let error = server.ingress().ingest(client.output().0);
    assert!(
        error
            .as_ref()
            .is_err_and(|error| matches!(error, Error::OutputAppend(cause)
                if cause.into_parts().0.get() == 13 && cause.into_parts().1 == 6
            )),
        "two window updates must exceed output capacity"
    );
    assert_eq!(server.queued(), 51);
    assert!((server.status().flow().recv_window()) == (conn_win));
    let active = server.status().streams().get(id);
    assert!((active.map(|(_, value)| value.recv_window())) == (Some(flow)));
    assert!((active.map(|(_, value)| value.state())) == (state));
    assert!(server.next_event().is_none());

    server.transfer().drain(usize::MAX);
    let _ = server
        .ingress()
        .resume()
        .expect("commit both window updates after releasing output");
    assert_eq!(
        capacity::Wire::new(server.output().0)
            .try_count(Type::WindowUpdate)
            .expect("capacity fixture"),
        2
    );
    assert!((server.status().flow().recv_window()) == (conn_win));
    assert!(
        (server
            .status()
            .streams()
            .get(id)
            .map(|(_, value)| value.recv_window()))
            == (Some(flow))
    );
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Data { ref data, .. }) if data.chunks().flatten().eq([9; 10].iter())
    ));
}
