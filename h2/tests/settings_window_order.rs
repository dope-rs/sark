pub mod common;

use common::{
    capacity::Upload,
    protocol::{
        Session,
        conn::{Control, Controls},
    },
};
use sark_core::manifold::schedule::Wake;
use sark_h2::{
    conn::{Error, config::Config},
    flow,
    frame::{
        Ack,
        numbers::{ErrorCode, SettingId},
    },
};

#[test]
fn rejects_window_overflow() {
    let (_, mut server, stream) = Upload::new(Config::default())
        .try_connect()
        .expect("open request stream");
    let initial = server.state().peer().initial_window_size;
    Session::new(&mut server)
        .try_feed(Control::new(stream.into_u32()).try_window(1))
        .expect("one extra byte of stream credit");
    let wire = Controls::new(Ack::Required)
        .try_settings(&[
            (SettingId::InitialWindowSize as u16, initial - 1),
            (SettingId::InitialWindowSize as u16, i32::MAX as u32),
            (SettingId::InitialWindowSize as u16, initial),
        ])
        .expect("repeated window settings");
    let error = wire
        .chunks(2)
        .find_map(|chunk| server.ingress().ingest(chunk).err())
        .expect("the intermediate window exceeds the protocol maximum");
    assert_eq!(
        error,
        Error::Adjust(flow::Adjust {
            value: initial as i32,
            committed: initial as i32,
            delta: i32::MAX - (initial as i32 - 1),
        })
    );
    assert_eq!(error.code(), ErrorCode::FlowControl);
    assert_eq!(server.state().peer().initial_window_size, initial);
    assert!(server.protocol().queued() == 0);
    assert!(server.next_event().is_none());
}

#[test]
fn validates_before_adjust() {
    let (_, mut server, stream) = Upload::new(Config::default())
        .try_connect()
        .expect("open request stream");
    let initial = server.state().peer().initial_window_size;
    let wire = Controls::new(Ack::Required)
        .try_settings(&[
            (SettingId::InitialWindowSize as u16, 1),
            (SettingId::InitialWindowSize as u16, 2),
            (SettingId::MaxFrameSize as u16, 15_000),
        ])
        .expect("invalid final setting");
    assert_eq!(
        server.ingress().ingest(&wire),
        Err(Error::Setting {
            id: SettingId::MaxFrameSize,
            value: 15_000,
        })
    );
    assert_eq!(
        server
            .state()
            .streams()
            .get(stream)
            .map(|(_, value)| value.send_window())
            .expect("stream window")
            .value(),
        initial as i32
    );
    assert_eq!(server.state().peer().initial_window_size, initial);
    assert!(server.protocol().queued() == 0);
}

#[test]
fn wakes_after_reopen() {
    let (_, mut server, stream) = Upload::new(Config::default())
        .try_connect()
        .expect("open request stream");
    let initial = server.state().peer().initial_window_size;
    let window = SettingId::InitialWindowSize as u16;
    Session::new(&mut server).assert_feed(Controls::new(Ack::Required).try_settings(&[
        (window, 0),
        (window, 0),
        (window, initial),
    ]));
    assert!(matches!(server.poll_wake(), Some(Wake::Stream(key)) if key.id() == stream));
}
