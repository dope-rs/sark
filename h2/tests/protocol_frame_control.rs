pub mod common;

use common::protocol::session::Frame;
use sark_h2::{
    frame::{
        Ack,
        controls::Settings,
        numbers::{ErrorCode, Flags, ParseError, Type},
        payload::{GoAway, Ping, PushPromise, WindowUpdate},
    },
    stream::Id,
};

#[test]
fn unknown_codes() {
    assert_eq!(ErrorCode::from_u32(0xdead_beef), ErrorCode::InternalError);
    let frame = Settings::new(Ack::Required, &[0xab, 0xcd, 0, 0, 0, 42]).expect("settings");
    assert!(frame.iter().eq([(None, 42)]));
}

#[test]
fn connection_only() {
    let ack = Frame::try_header(0, Type::Settings, Flags::ACK, 3).expect("ack");
    let ping = Frame::try_header(8, Type::Ping, 0, 1).expect("ping");
    for (head, error) in [
        (ack, Settings::parse(ack, &[]).err()),
        (ping, Ping::parse(ping, &[0; 8]).err()),
    ] {
        assert_eq!(
            error,
            Some(ParseError::Connection {
                kind: head.kind,
                actual: head.stream_id
            })
        );
    }
}

#[test]
fn control_values() {
    let push = Frame::try_header(4, Type::PushPromise, 0, 1).expect("push");
    assert_eq!(
        PushPromise::parse(push, &[0; 4]).err(),
        Some(ParseError::Promise {
            stream: Id::FIRST_CLIENT,
            promised: Id::CONNECTION,
        })
    );
    let go = Frame::try_header(7, Type::GoAway, 0, 0).expect("goaway");
    assert_eq!(
        GoAway::parse(go, &[0; 7]).err(),
        Some(ParseError::FrameMinimum {
            kind: Type::GoAway,
            actual: 7,
            minimum: 8,
        })
    );
    let win = Frame::try_header(4, Type::WindowUpdate, 0, 1).expect("window");
    assert_eq!(
        WindowUpdate::parse(win, &[0; 4]).err(),
        Some(ParseError::ZeroIncrement)
    );
    let max = WindowUpdate::parse(win, &[0xff; 4]).expect("reserved bit");
    assert_eq!(max.increment.get(), 0x7fff_ffff);
}
