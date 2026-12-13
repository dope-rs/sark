use crate::common::{
    conn::{Connection as _, next_event, payload::Write as _},
    field::{REQUEST, entry},
    ledger::{Encoder as _, Section as _},
    message::{
        Frame as _,
        capacity::Capacity as _,
        qpack::{Kind, Wire as _},
    },
    qpack,
};

use dope_quic::{errors::Code, wire::stream::Id};
use o3::buffer::{resident, storage};
use sark_core::manifold::stream::Boundary;
use sark_core::{http::field::metadata::block, literal};
use sark_h3::{
    conn::{
        Connection, Error,
        event::Event,
        io::{Receive, Resume},
        options::Config,
        output::Content,
    },
    frame::{Prefix, STREAM_TYPE_QPACK_DECODER, STREAM_TYPE_QPACK_ENCODER, TYPE_HEADERS},
    link::{Handoff, Status},
    qpack::{encoder::Encoder, stream::Instruction},
};

#[test]
fn rank_shift() {
    let mut config = Config::qpack();
    config.qpack.decoder.blocked_streams = 2;
    let mut conn = Connection::<_, _, block::Plan>::with_config(config).expect("server");
    let (block, setup) = Kind::Request
        .try_blocked(Id::ZERO)
        .expect("dynamic section");
    let head = block.try_frame(TYPE_HEADERS).expect("HEADERS");
    let other = Id::new(4).expect("colliding stream");
    for id in [Id::ZERO, other] {
        Receive::new(&mut conn)
            .append(id, &head, Boundary::End)
            .expect("blocked HEADERS");
        assert!(Receive::new(&mut conn).is_blocked(id));
    }
    let miss = Id::new(8192).expect("distinct bucket");
    assert!(!Receive::new(&mut conn).is_blocked(miss));
    for (reset, blocked) in [(miss, Id::ZERO), (Id::ZERO, other)] {
        Receive::new(&mut conn)
            .reset(reset, None, Code::ZERO)
            .expect("reset");
        assert!(matches!(
            next_event(&mut conn).expect("reset"),
            Some(Event::Reset { stream_id, .. }) if stream_id == reset.into()
        ));
        assert!(Receive::new(&mut conn).is_blocked(blocked));
    }
    Receive::new(&mut conn)
        .append(
            Id::new(2).expect("encoder stream"),
            setup.try_wire().expect("encoder input"),
            Boundary::More,
        )
        .expect("resume shifted stream");
    assert!(matches!(
        next_event(&mut conn).expect("resumed HEADERS"),
        Some(Event::Headers { message, head }) if message.stream_id() == other.into()
            && message.boundary() == Boundary::End
            && head.fields().get(b"x-dynamic") == Some(b"retained".as_slice())
    ));
    assert!(next_event(&mut conn).expect("drained").is_none());
}

#[test]
fn cancel_partial_headers() {
    let field = literal!(entry(b"x-retained", b"value"));
    let mut sender = Encoder::try_dynamic(256, 1, 1).expect("encoder");
    sender.encode_for(8, [field]).expect("insert");
    let _ = sender.take_wire();
    let section = sender.encode_for(0, [field]).expect("section").into_wire();
    assert_ne!(section[0], 0);
    let mut wire = section.try_frame(TYPE_HEADERS).expect("frame");
    wire.pop().expect("partial field section");
    let mut receiver = Connection::<_, _, block::Plan>::try_limited().expect("connection");
    receiver
        .control()
        .open_decoder(Id::new(3).expect("decoder"))
        .expect("prefix");
    receiver
        .control()
        .open_encoder(Id::new(7).expect("encoder"))
        .expect("wire budget full");
    Receive::new(&mut receiver)
        .append(Id::ZERO, wire, Boundary::More)
        .expect("partial headers");
    let code = Code::from_u16(42);
    assert!(matches!(
        Receive::new(&mut receiver).reset(Id::ZERO, None, code),
        Err((Error::Feedback(_), _))
    ));
    let _ = receiver
        .events()
        .poll_write()
        .expect("prefix")
        .expect("queued prefix");
    Receive::new(&mut receiver)
        .reset(Id::ZERO, None, code)
        .expect("retry after prefix");
    let cancel = receiver
        .events()
        .poll_write()
        .expect("feedback")
        .expect("cancel")
        .try_bytes()
        .expect("H3 wire bytes");
    assert!(
        Instruction::decode(&cancel)
            == Ok(Some((Instruction::StreamCancellation { stream_id: 0 }, 1)))
    );
    sender.ingest(&cancel).expect("release references");
    assert!(sender.try_field(4, field).expect("reused section"));
}

#[test]
fn reset_unblocks_next() {
    let dynamic = literal!(entry(b"x-dynamic", b"retained"));
    let mut sender = Encoder::try_dynamic(256, 8, 1).expect("encoder");
    sender.encode_for(8, [dynamic]).expect("insert");
    let code = sender.take_wire();
    let [method, scheme, host, _] = REQUEST;
    let path = literal!(entry(b":path", b"/blocked"));
    let blocked = sender
        .encode_for(0, [method, scheme, host, path, dynamic])
        .expect("blocked section")
        .into_wire();
    assert_ne!(blocked[0], 0);

    let mut config = Config::qpack();
    config.egress.write_capacity = 2;
    let mut receiver = Connection::<_, _, block::Plan>::with_config(config).expect("server");
    Receive::new(&mut receiver)
        .append(
            Id::ZERO,
            blocked.try_frame(TYPE_HEADERS).expect("HEADERS"),
            Boundary::More,
        )
        .expect("block first request");
    assert!(next_event(&mut receiver).expect("blocked").is_none());
    let error = Code::from_u16(42);
    Receive::new(&mut receiver)
        .reset(Id::ZERO, None, error)
        .expect("cancel blocked section");
    assert!(
        receiver
            .events()
            .poll_write()
            .expect("no decoder")
            .is_none()
    );

    let control = Id::new(7).expect("control");
    let decoder = Id::new(3).expect("decoder");
    receiver.control().open(control).expect("control");
    receiver.control().open_decoder(decoder).expect("decoder");
    for opening in [true, false] {
        if !opening {
            Receive::new(&mut receiver)
                .append(
                    Id::new(2).expect("encoder"),
                    code.try_wire().expect("encoder instructions"),
                    Boundary::More,
                )
                .expect("delayed insert");
        }
        let output = receiver
            .events()
            .poll_write()
            .expect("output")
            .expect("feedback");
        assert_eq!(output.stream_id(), decoder);
        let Content::Wire {
            prefix: Prefix::Inline(prefix),
            payload: None,
        } = output.content
        else {
            panic!("inline decoder feedback");
        };
        let mut bytes = prefix.as_ref();
        if opening {
            bytes = bytes
                .strip_prefix(STREAM_TYPE_QPACK_DECODER.pack().as_ref())
                .expect("decoder prefix");
            assert!(
                Instruction::decode(bytes)
                    == Ok(Some((Instruction::StreamCancellation { stream_id: 0 }, 1)))
            );
            let next = receiver
                .events()
                .poll_write()
                .expect("output")
                .expect("control");
            assert_eq!(next.stream_id(), control);
            assert!(matches!(
                next_event(&mut receiver).expect("reset"),
                Some(Event::Reset { stream_id, error_code, .. })
                    if stream_id == Id::ZERO.into() && error_code == error
            ));
        }
        assert_eq!(sender.ingest(bytes).expect("feedback"), bytes.len());
    }

    let id = Id::new(4).expect("next request");
    let path = literal!(entry(b":path", b"/next"));
    let next = sender
        .encode_for(id.get(), [method, scheme, host, path, dynamic])
        .expect("next section")
        .into_wire();
    assert_ne!(next[0], 0);
    Receive::new(&mut receiver)
        .append(
            id,
            next.try_frame(TYPE_HEADERS).expect("HEADERS"),
            Boundary::End,
        )
        .expect("next request");
    assert!(matches!(
        next_event(&mut receiver).expect("resumed headers"),
        Some(Event::Headers { message, head }) if message.stream_id() == id.into()
            && head.fields().get(b"x-dynamic") == Some(b"retained".as_slice())
    ));
}

#[test]
fn feedback_resumes_commit() {
    let mut config = Config::default();
    config.qpack.decoder.table_bytes = 128;
    config.egress.wire_bytes = 2;
    let mut receiver = Connection::<_, _, block::Response>::with_config(config).expect("client");
    let decoder = Id::new(2).expect("decoder");
    let encoder = Id::new(3).expect("peer encoder");
    receiver
        .control()
        .open_decoder(decoder)
        .expect("decoder prefix");
    receiver
        .control()
        .open_encoder(Id::new(6).expect("local encoder"))
        .expect("wire budget full");

    let mut input = STREAM_TYPE_QPACK_ENCODER.pack().as_ref().to_vec();
    for command in [
        qpack::Instruction::Capacity(128),
        qpack::Instruction::Insert {
            name: b"x-transaction",
            value: b"once",
        },
        qpack::Instruction::Duplicate(0),
    ] {
        command.try_encode(&mut input).expect("encoder instruction");
    }
    Receive::new(&mut receiver)
        .append(encoder, input, Boundary::More)
        .expect("encoder input");
    assert!(Receive::new(&mut receiver).is_blocked(encoder));

    for opening in [true, false] {
        let output = receiver
            .events()
            .poll_write()
            .expect("output")
            .expect("decoder write");
        assert_eq!(output.stream_id(), decoder);
        let bytes = output.try_bytes().expect("decoder wire");
        if opening {
            assert_eq!(bytes, STREAM_TYPE_QPACK_DECODER.pack().as_ref());
            assert!(!Receive::new(&mut receiver).is_blocked(encoder));
        } else {
            assert!(matches!(
                Instruction::decode(&bytes),
                Ok(Some((Instruction::InsertCountIncrement { increment }, 1))) if increment.get() == 2
            ));
        }
    }
}

#[test]
fn credit_waits_for_unblock() {
    let dynamic = literal!(entry(b"x-credit", b"retained"));
    let mut sender = Encoder::try_dynamic(256, 8, 1).expect("encoder");
    sender.encode_for(8, [dynamic]).expect("insert");
    let code = sender.take_wire();
    let [method, scheme, host, _] = REQUEST;
    let path = literal!(entry(b":path", b"/credit"));
    let mut wire = sender
        .encode_for(0, [method, scheme, host, path, dynamic])
        .expect("credit section")
        .into_wire()
        .try_frame(TYPE_HEADERS)
        .expect("HEADERS");
    let wire_len = wire.len();
    let owner = storage::Shared::try_from(&mut wire).expect("shared frame");
    let mut config = Config::qpack();
    config.streams.capacity = 1;
    let mut receiver = Connection::<_, _, block::Plan>::with_config(config).expect("server");
    assert!(matches!(
        Receive::new(&mut receiver).hold(
            Id::ZERO,
            storage::Shared::<resident::State<'_>>::from(owner),
            Boundary::More,
        ),
        Handoff::Accepted(Ok(Status::Suspended))
    ));
    assert!(
        receiver
            .events()
            .poll_credit()
            .expect("suspended")
            .is_none()
    );

    let encoder = Id::new(2).expect("encoder");
    Receive::new(&mut receiver)
        .append(encoder, &[0xc0, 0, 0, 0], Boundary::More)
        .expect("fragmented critical stream type has reserved admission");
    let mut input = Vec::with_capacity(4 + code.len());
    input.extend_from_slice(&[0, 0, 0, 2]);
    input.extend_from_slice(&code);
    Receive::new(&mut receiver)
        .append(encoder, input, Boundary::More)
        .expect("complete critical stream type and insert");
    assert!(
        receiver.events().poll_credit().expect("credit")
            == Some((Id::ZERO, wire_len, Resume::Ready))
    );
    assert!(receiver.events().poll_credit().expect("drained").is_none());
    assert!(matches!(
        next_event(&mut receiver).expect("headers"),
        Some(Event::Headers { message, .. })
            if message.stream_id() == Id::ZERO.into() && message.boundary() == Boundary::More
    ));
}
