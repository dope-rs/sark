use sark_core::manifold::stream::Boundary;
use sark_h2::{
    frame,
    frame::{
        Ack,
        controls::{Priority, RstStream, Settings},
        layout,
        layout::{Data, Headers, Sharing},
        numbers::{ErrorCode, Increment, SettingId},
        payload::{Continuation, GoAway, Payload, Ping, PushPromise, WindowUpdate},
    },
    stream::Id,
};

#[test]
fn frames_round_trip() {
    let params = [
        (SettingId::HeaderTableSize, 4096u32),
        (SettingId::EnablePush, 0),
        (SettingId::MaxConcurrentStreams, 100),
        (SettingId::InitialWindowSize, 65535),
        (SettingId::MaxFrameSize, 16384),
        (SettingId::MaxHeaderListSize, 8192),
    ];
    let bytes = params.map(|(id, value)| {
        let [a, b] = (id as u16).to_be_bytes();
        let [c, d, e, f] = value.to_be_bytes();
        [a, b, c, d, e, f]
    });
    let multi = Settings::new(Ack::Required, bytes.as_flattened()).expect("settings");
    assert!(multi.iter().eq(params.map(|(id, value)| (Some(id), value))));

    let id = |value| Id::new(value).expect("stream");
    let end = frame::Block::End;
    let priority = layout::Priority {
        sharing: Sharing::Shared,
        dependency: Id::FIRST_SERVER,
        weight: 15,
    };
    let mut out = Vec::new();
    for frame in [
        Payload::Data(Data::new(id(7), Boundary::End, b"hello world").expect("data")),
        Payload::Headers(
            Headers::new(id(3), Boundary::More, end, None, b"\x82\x86\x84").expect("headers"),
        ),
        Payload::Priority(Priority::new(id(9), priority).expect("priority")),
        Payload::RstStream(RstStream::new(id(13), ErrorCode::Cancel).expect("reset")),
        Payload::Settings(Settings::new(Ack::Complete, &[]).expect("ack")),
        Payload::Settings(multi),
        Payload::PushPromise(PushPromise::new(id(3), id(4), end, b"\x82\x86").expect("promise")),
        Payload::Ping(Ping {
            ack: Ack::Complete,
            opaque: [1, 2, 3, 4, 5, 6, 7, 8],
        }),
        Payload::GoAway(GoAway::new(Id::CONNECTION, ErrorCode::NoError, &[]).expect("goaway")),
        Payload::GoAway(GoAway::new(id(101), ErrorCode::ProtocolError, b"goodbye").expect("debug")),
        Payload::WindowUpdate(WindowUpdate {
            stream_id: id(7),
            increment: Increment::new(65_535).expect("credit"),
        }),
        Payload::WindowUpdate(WindowUpdate {
            stream_id: Id::CONNECTION,
            increment: Increment::new(1).expect("credit"),
        }),
        Payload::Continuation(Continuation::new(id(3), end, b"\x82\x86").expect("continuation")),
    ] {
        out.clear();
        frame.encode(&mut out).expect("encode");
        let (parsed, consumed) = Payload::parse(&out).expect("parse");
        assert_eq!(consumed, out.len());
        assert!(parsed == frame);
    }
}
