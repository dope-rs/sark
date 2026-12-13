use sark_h3::{conn::io::Send, frame::ErrorCode};
use sark_http::field::metadata::{block, section::rules};
use sark_http::literal;

use crate::common::{
    conn::{
        build::{self, Fields as _},
        next_event,
    },
    field::entry,
    message::promise::{Authority, Push as _},
    stream::Stream as _,
};

pub mod common;

use dope_quic::{
    errors::Code,
    wire::{stream::Id, varint::VarInt},
};
use o3::buffer::write::Sink as _;
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection, Error,
        event::{Completion, Event, Frame, Phase, Role, Site, Violation},
        io::Receive,
        output::Content,
    },
    frame::{Payload, STREAM_TYPE_CONTROL, TYPE_CANCEL_PUSH, TYPE_PUSH_PROMISE, TYPE_SETTINGS},
};

const CANCEL_PUSH_17: [u8; 3] = [0x03, 1, 17];

fn assert_cancelled(
    mut conn: Connection<'_, rules::RetainRaw, impl rules::Push, block::Response>,
    block: &[u8],
) {
    let control = Id::new(2).expect("control stream id");
    conn.control().open(control).expect("open control stream");
    {
        let setup = conn
            .events()
            .poll_write()
            .expect("poll prefix")
            .expect("control prefix");
        assert_eq!(setup.stream_id(), control);
    }

    Send::new(&mut conn).max_push(17).expect("push grant");
    let _ = conn.events().poll_write().expect("grant write");
    let promise = VarInt::from_u8(17)
        .try_promise(block)
        .expect("push fixture");
    Receive::new(&mut conn)
        .append(Id::ZERO, promise, Boundary::More)
        .expect("unauthorized promise must be consumed");
    assert!(
        next_event(&mut conn)
            .expect("poll cancelled promise")
            .is_none()
    );

    let write = conn
        .events()
        .poll_write()
        .expect("poll cancellation")
        .expect("cancel push");
    assert_eq!(write.stream_id(), control);
    assert!(
        matches!(&write.content, Content::Wire { prefix, payload: None } if **prefix == CANCEL_PUSH_17)
    );
}

#[test]
fn promise_requires_request() {
    let block = Authority.try_block().expect("promised request");
    let promise = VarInt::from_u8(17).try_promise(&block).expect("promise");
    let invalid = VarInt::from_u8(9).try_stream(&promise).expect("push wire");
    for (id, wire, nested) in [
        (17, promise, None),
        (
            9,
            VarInt::from_u8(9).try_promise(&block).expect("promise"),
            Some(invalid),
        ),
    ] {
        let mut conn = Authority::try_request(17).expect("request");
        Receive::new(&mut conn)
            .append(Id::ZERO, wire, Boundary::More)
            .expect("request stream promise");
        assert!(matches!(
            next_event(&mut conn).expect("promise"),
            Some(Event::PushPromise { message, push_id, .. })
                if push_id == id && message.stream_id() == Id::ZERO.into()
        ));
        if let Some(invalid) = nested {
            assert_eq!(
                Receive::new(&mut conn).append(
                    Id::new(3).expect("stream id"),
                    invalid,
                    Boundary::More
                ),
                Err(Error::FrameUnexpected(Violation::Receive(Frame {
                    stream_id: 3,
                    kind: TYPE_PUSH_PROMISE.get(),
                    role: Role::Client,
                    site: Site::Push(Phase::Idle),
                })))
            );
        }
    }
}

#[test]
fn final_promise_owns_fin() {
    let mut wire = [literal!(entry(b":status", b"200"))]
        .try_headers()
        .expect("response headers");
    wire.extend(
        VarInt::from_u8(17)
            .try_promise(&Authority.try_block().expect("promised request"))
            .expect("push fixture"),
    );
    let mut conn = Authority::try_request(17).expect("request");
    Receive::new(&mut conn)
        .append(Id::ZERO, wire, Boundary::End)
        .expect("final push promise request stream must be valid");

    assert!(
        matches!(next_event(&mut conn).expect("initial headers must poll"), Some(Event::Headers {
            message,
            ..
        }) if message.boundary() == Boundary::More)
    );
    assert!(
        matches!(next_event(&mut conn).expect("final push promise must poll"), Some(Event::PushPromise {
            message,
            push_id: 17,
            ..
        }) if message.stream_id() == Id::ZERO.into()
            && matches!(message.boundary(), Boundary::End))
    );
    assert!(
        next_event(&mut conn)
            .expect("drained request stream must poll")
            .is_none()
    );
}

#[test]
fn reset_keeps_promise() {
    let response = [literal!(entry(b":status", b"200"))]
        .try_headers()
        .expect("response headers");
    let push = VarInt::ZERO;
    let promise = push
        .try_promise(&Authority.try_block().expect("promised request"))
        .expect("promise frame");
    for boundary in [Boundary::More, Boundary::End] {
        let mut conn = Authority::try_request(push.get()).expect("request");
        Receive::new(&mut conn)
            .append(Id::ZERO, response.clone(), Boundary::More)
            .expect("response headers");
        Receive::new(&mut conn)
            .append(Id::ZERO, promise.clone(), boundary)
            .expect("admitted promise");
        let code = Code::from_u16(42);
        Receive::new(&mut conn)
            .reset(Id::ZERO, Some(Id::ZERO.into()), code)
            .expect("parent reset");
        assert!(matches!(
            next_event(&mut conn).expect("preserved promise"),
            Some(Event::PushPromise { message, push_id: 0, head })
                if message.stream_id() == Id::ZERO.into()
                    && message.boundary() == Boundary::More
                    && head.fields().get(b":path") == Some(b"/asset".as_slice())
        ));
        assert!(matches!(
            next_event(&mut conn).expect("parent terminal"),
            Some(Event::Reset { stream_id, error_code, .. })
                if stream_id == Id::ZERO.into() && error_code == code
        ));
        Receive::new(&mut conn)
            .append(
                Id::new(3).expect("push stream"),
                push.try_stream(&response).expect("push response"),
                Boundary::End,
            )
            .expect("independent push remains live");
        assert!(matches!(
            next_event(&mut conn).expect("push response"),
            Some(Event::PushHeaders { message, push_id: 0, .. })
                if message.boundary() == Boundary::End
        ));
    }
}

#[test]
fn push_fin_after_headers() {
    let mut conn = Authority::try_request(0).expect("request");
    let promise = VarInt::ZERO
        .try_promise(&Authority.try_block().expect("promised request"))
        .expect("promise");
    Receive::new(&mut conn)
        .append(Id::ZERO, promise, Boundary::More)
        .expect("promise before push stream");
    assert!(matches!(
        next_event(&mut conn).expect("promise event"),
        Some(Event::PushPromise { push_id: 0, .. })
    ));
    let id = Id::new(3).expect("push stream");
    let headers = [literal!(entry(b":status", b"200"))]
        .try_headers()
        .expect("headers");
    Receive::new(&mut conn)
        .append(
            id,
            VarInt::ZERO.try_stream(&headers).expect("push wire"),
            Boundary::More,
        )
        .expect("push headers");
    assert!(matches!(
        next_event(&mut conn).expect("headers"),
        Some(Event::PushHeaders { push_id: 0, .. })
    ));
    Receive::new(&mut conn)
        .append(id, &[], Boundary::End)
        .expect("push fin");
    let finished = next_event(&mut conn)
        .expect("completion")
        .expect("finished");
    assert!(matches!(finished.completion(), Completion::End(stream) if stream == id.into()));
}

#[test]
fn cancels_denied_promises() {
    let conn = Connection::<_, _, block::Response>::new().expect("default client");
    assert_cancelled(conn, &Authority.try_block().expect("valid request"));

    let [get, scheme, path, host] = Authority::FIELDS;
    let post = literal!(entry(b":method", b"POST"));
    let body = literal!(entry(b"content-length", b"1"));
    let empty = literal!(entry(b":authority", b""));
    let foreign = literal!(entry(b":authority", b"foreign.example"));
    for fields in [
        &[get, scheme, path][..],
        &[get, scheme, path, empty],
        &[get, scheme, path, foreign],
        &[post, scheme, literal!(entry(b":path", b"/unsafe")), host],
        &[
            get,
            scheme,
            literal!(entry(b":path", b"/content")),
            host,
            body,
        ],
    ] {
        let conn = Connection::with_push::<Authority>().expect("push policy");
        assert_cancelled(conn, &fields.try_block().expect("promise fields"));
    }
}

#[test]
fn settings_lead_control() {
    let mut wire = Vec::new();
    wire.write_slices([STREAM_TYPE_CONTROL.pack().as_ref(), &CANCEL_PUSH_17])
        .expect("control stream with CANCEL_PUSH");
    let mut conn = Connection::<_, _, block::Plan>::new()
        .expect("default H3 server configuration must be valid");

    assert!(
        Receive::new(&mut conn).append(Id::new(2).expect("stream id"), wire, Boundary::More)
            == Err(Error::MissingSettings(Frame {
                stream_id: 2,
                kind: TYPE_CANCEL_PUSH.get(),
                role: Role::Server,
                site: Site::Control,
            }))
    );
}

#[test]
fn settings_are_unique() {
    let mut wire = build::try_settings(&[]).expect("first settings frame must encode");
    Payload::encode(TYPE_SETTINGS, &[], &mut wire).expect("second settings frame must encode");
    let mut conn = Connection::<_, _, block::Plan>::new()
        .expect("default H3 server configuration must be valid");

    Receive::new(&mut conn)
        .append(Id::new(2).expect("stream id"), wire, Boundary::More)
        .expect("first settings frame must be accepted");
    assert!(matches!(
        next_event(&mut conn).expect("first settings frame must poll"),
        Some(Event::Settings(_))
    ));
    assert!(
        matches!(next_event(&mut conn), Err(error) if error.code::<false>() == ErrorCode::FrameUnexpected && error == Error::DuplicateSettings(Frame {
            stream_id: 2,
            kind: TYPE_SETTINGS.get(),
            role: Role::Server,
            site: Site::Control,
        }))
    );
}

#[test]
fn cancellation_ids() {
    let mut wire = build::try_settings(&[]).expect("settings");
    wire.extend_from_slice(&CANCEL_PUSH_17);
    let mut conn = Connection::<_, _, block::Response>::new()
        .expect("default H3 client configuration must be valid");
    conn.allow_push(Role::Client, 17).expect("push grant");
    Receive::new(&mut conn)
        .append(Id::new(3).expect("stream id"), wire, Boundary::More)
        .expect("client control stream frames must parse through settings");
    assert!(matches!(
        next_event(&mut conn).expect("client settings must poll"),
        Some(Event::Settings(_))
    ));
    assert!(matches!(
        next_event(&mut conn),
        Ok(Some(Event::CancelPush { push_id: 17 }))
    ));

    let mut conn = Connection::<_, _, block::Plan>::new()
        .expect("default H3 server configuration must be valid");
    conn.allow_push(Role::Server, 17).expect("push grant");
    conn.promise(17).expect("push promise");
    Receive::new(&mut conn)
        .append(
            Id::new(2).expect("stream id"),
            CANCEL_PUSH_17.to_vec(),
            Boundary::More,
        )
        .expect("server cancel-push control stream must be valid");
    assert!(matches!(
        next_event(&mut conn),
        Ok(Some(Event::CancelPush { push_id: 17 }))
    ));
}
