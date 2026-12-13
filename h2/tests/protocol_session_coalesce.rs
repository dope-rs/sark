use crate::common::protocol::Session;
use common::{
    hpack::{Fields, GET},
    protocol::{conn::Control, session::Frame},
};
use sark_h2::conn::{event::Event, machine::Connection};
use sark_http::{field::metadata::block::Plan, literal};

use crate::common::headers::entry;

pub mod common;

use o3::buffer::storage;
use o3::depot::arena::slab;
use sark_h2::stream;
use std::ops::ControlFlow;

use sark_core::manifold::{client::io, stream::Boundary};
use sark_h2::{
    conn::machine::streams::Writer,
    frame,
    frame::{
        layout::Header,
        numbers::{ErrorCode, Type},
    },
};

type Key = slab::raw::Packed<stream::Id, stream::Issuer>;

const SEND: usize = 16_384;

fn open(conn: &mut Connection<'_, Plan>, streams: u32) -> Vec<Key> {
    let block = Fields::new(&GET).try_encode().expect("request block");
    let mut keys = Vec::new();
    for index in 0..streams {
        Session::new(conn).assert_feed(
            Frame::new(2 * index + 1, &block).try_headers(Boundary::End, frame::Block::End),
        );
        let Some(Event::Head { stream_id: key, .. }) =
            Session::new(conn).try_event().expect("decode request")
        else {
            panic!("expected request headers");
        };
        keys.push(key);
    }
    conn.consume(usize::MAX);
    keys
}

fn respond(conn: &mut Connection<'_, Plan>, key: Key, body: usize) -> usize {
    conn.egress()
        .respond_key(key, [literal!(entry(b":status", b"200"))], Boundary::More)
        .expect("response head");
    let mut payload = storage::Shared::try_copy(&vec![b'x'; body]).expect("response owner");
    match Writer::try_parts(conn.egress(), key, &[], &mut payload, 0, Boundary::End) {
        Ok(ControlFlow::Continue(written)) => written,
        _ => panic!("retained response body"),
    }
}

fn drain(conn: &mut Connection<'_, Plan>) -> Vec<Vec<u8>> {
    let mut sends = Vec::new();
    loop {
        let mut buffer = [0; SEND];
        match conn.take_write(&mut buffer).expect("take one send") {
            io::Output::Buffered(0) => return sends,
            io::Output::Buffered(len) => sends.push(buffer[..len].to_vec()),
            io::Output::Split {
                prefix_len: used,
                body,
            } => {
                let mut wire = buffer[..used].to_vec();
                for part in &body {
                    wire.extend_from_slice(part);
                }
                sends.push(wire);
            }
        }
    }
}

fn frames(sends: &[Vec<u8>]) -> Vec<(Type, u32, usize, bool)> {
    let wire = sends.concat();
    let mut rest = wire.as_slice();
    let mut out = Vec::new();
    while !rest.is_empty() {
        let head = Header::parse(rest).expect("complete frame header");
        let length = head.length.into_usize();
        out.push((
            head.kind,
            head.stream_id.into_u32(),
            length,
            head.flags.0 & 1 == 1,
        ));
        rest = &rest[frame::HEADER_LEN + length..];
    }
    out
}

#[test]
fn bodies_share_send() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let keys = open(&mut conn, 4);
    for key in &keys {
        assert_eq!(respond(&mut conn, *key, 1_000), 1_000);
    }
    let sends = drain(&mut conn);
    assert_eq!(sends.len(), 1, "four queued responses leave in one send");
    let seen = frames(&sends);
    let expected: Vec<_> = (0..4u32)
        .flat_map(|index| {
            let id = 2 * index + 1;
            [(Type::Headers, id, 1, false), (Type::Data, id, 1_000, true)]
        })
        .collect();
    assert_eq!(seen, expected);
}

#[test]
fn retries_inline_suffix() {
    use common::protocol::conn::Controls;
    use o3::buffer::write::Sink as _;
    use sark_core::life::{mode::Disabled, owners};
    use sark_h2::{conn::DataBlock, frame::numbers::SettingId, server::response::Pending};

    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let window = SettingId::InitialWindowSize as u16;
    Session::new(&mut conn)
        .assert_feed(Controls::new(frame::Ack::Required).try_settings(&[(window, 1)]));
    Session::new(&mut conn).try_drain().expect("stream credit");
    let key = open(&mut conn, 1)[0];
    conn.egress()
        .respond_key(key, [literal!(entry(b":status", b"200"))], Boundary::More)
        .expect("response head");
    conn.consume(usize::MAX);

    let mut pending = Pending::default();
    pending
        .try_inline(3)
        .expect("inline slot")
        .frame(|mut slot| {
            slot.write_slice(b"abc").expect("body fits");
            slot.try_complete()
        })
        .expect("complete body");
    let mut mode = Disabled(());
    let mut owner = owners::Sink::new(&mut mode, ());
    for (credit, written, left) in [(0, 1, 2), (0, 0, 2), (2, 2, 0)] {
        if credit != 0 {
            Session::new(&mut conn).assert_feed(Control::new(1).try_window(credit));
        }
        let mut writer = Writer::new(conn.egress(), key).expect("active stream");
        let sent = writer
            .send_pending::<false, _, _>(&mut pending, Boundary::End, &mut owner)
            .expect("inline DATA");
        assert_eq!((sent.bytes, pending.len()), (written, left));
        assert_eq!(sent.blocked, (left != 0).then_some(DataBlock::StreamFlow));
        writer.finish();
    }
    assert!(pending.is_empty());
    let first = Frame::new(1, b"a")
        .try_data(Boundary::More)
        .expect("prefix");
    let last = Frame::new(1, b"bc")
        .try_data(Boundary::End)
        .expect("suffix");
    assert_eq!(drain(&mut conn).concat(), [first, last].concat());
}

#[test]
fn gathers_cut_body() {
    use o3::buffer::{pool, resident, segments, storage::NonEmpty};
    use sark_core::life::{mode::Disabled, owners};
    use sark_h2::server::response;

    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let key = open(&mut conn, 1)[0];
    conn.egress()
        .respond_key(key, [literal!(entry(b":status", b"200"))], Boundary::More)
        .expect("response head");
    conn.consume(usize::MAX);

    let mut bytes = [b'x'; SEND + 1];
    bytes[SEND] = b'y';
    let pool = pool::Pool::try_new(1, bytes.len()).expect("pool");
    let slot = NonEmpty::try_from((pool.acquire().expect("slot"), &bytes)).expect("body fits");
    let held = NonEmpty::<storage::Shared>::from(slot);
    let payload = NonEmpty::<storage::Shared<resident::State<'_>>>::from(held);
    let mut pending = response::Pending::from(segments::raw::Data::from(payload));
    let mut mode = Disabled(());
    let mut owner = owners::Sink::new(&mut mode, ());
    let mut writer = Writer::new(conn.egress(), key).expect("active stream");
    for count in [SEND, 1] {
        let sent = writer
            .send_pending::<false, _, _>(&mut pending, Boundary::End, &mut owner)
            .expect("retained DATA");
        assert_eq!(sent.bytes, count);
    }
    writer.finish();
    assert!(pending.is_empty());

    let mut prefix = [0; SEND + 2 * frame::HEADER_LEN];
    let io::Output::Split {
        prefix_len: used,
        body,
    } = conn.take_write(&mut prefix).expect("gather")
    else {
        panic!("expected retained tail");
    };
    let (first, last) = prefix[..used].split_at(SEND + frame::HEADER_LEN);
    assert_eq!(
        first,
        Frame::new(1, &bytes[..SEND])
            .try_data(Boundary::More)
            .expect("first DATA")
    );
    assert_eq!(
        last,
        Frame::try_header(1, Type::Data, 1, 1)
            .expect("final DATA")
            .wire_bytes()
    );
    assert_eq!(body.contiguous(), Some(&bytes[SEND..]));
    assert_eq!(pool.available(), 0);
    drop(body);
    assert_eq!(pool.available(), 1);
}

#[test]
fn large_body_stays_split() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let keys = open(&mut conn, 3);
    assert_eq!(respond(&mut conn, keys[0], 1_000), 1_000);
    assert_eq!(respond(&mut conn, keys[1], 16_000), 16_000);
    assert_eq!(respond(&mut conn, keys[2], 1_000), 1_000);
    let sends = drain(&mut conn);
    assert_eq!(
        sends.len(),
        2,
        "one body exceeds the rest of the first send"
    );
    assert_eq!(sends[0].len(), 10 + 1_009 + 10 + 16_009);
    assert_eq!(
        frames(&sends),
        [
            (Type::Headers, 1, 1, false),
            (Type::Data, 1, 1_000, true),
            (Type::Headers, 3, 1, false),
            (Type::Data, 3, 16_000, true),
            (Type::Headers, 5, 1, false),
            (Type::Data, 5, 1_000, true),
        ]
    );
}

#[test]
fn window_bounds_data() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let keys = open(&mut conn, 40);
    let mut granted = 0;
    let mut blocked = None;
    for (index, key) in keys.iter().enumerate() {
        conn.egress()
            .respond_key(*key, [literal!(entry(b":status", b"200"))], Boundary::More)
            .expect("response head");
        let mut payload = storage::Shared::try_copy(&[b'x'; 2_000]).expect("response owner");
        match Writer::try_parts(conn.egress(), *key, &[], &mut payload, 0, Boundary::End) {
            Ok(ControlFlow::Continue(written)) => {
                granted += written;
                if written < 2_000 {
                    blocked = Some((index, payload));
                    break;
                }
            }
            Ok(ControlFlow::Break(_)) => {
                blocked = Some((index, payload));
                break;
            }
            Err(error) => panic!("response body: {error:?}"),
        }
    }
    let (index, mut payload) = blocked.expect("connection window ends the batch");
    assert_eq!(granted, 65_535);
    let before = drain(&mut conn);
    let data: usize = frames(&before)
        .iter()
        .filter(|frame| frame.0 == Type::Data)
        .map(|frame| frame.2)
        .sum();
    assert_eq!(data, 65_535);
    assert!(before.len() <= 65_535usize.div_ceil(SEND - 2_100) + 1);

    Session::new(&mut conn).assert_feed(Control::new(0).try_window(1_000));
    while Session::new(&mut conn)
        .try_event()
        .expect("decode window update")
        .is_some()
    {}
    let rest = payload.len();
    let sent = match Writer::try_parts(
        conn.egress(),
        keys[index],
        &[],
        &mut payload,
        0,
        Boundary::End,
    ) {
        Ok(ControlFlow::Continue(written)) => written,
        _ => panic!("window update admits more data"),
    };
    assert_eq!(sent, rest.min(1_000));
    let after = drain(&mut conn);
    assert_eq!(after.len(), 1);
    assert_eq!(
        frames(&after),
        [(Type::Data, 2 * index as u32 + 1, sent, sent == rest)]
    );
}

#[test]
fn reset_drops_body() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let keys = open(&mut conn, 3);
    assert_eq!(respond(&mut conn, keys[0], 1_000), 1_000);
    conn.egress()
        .respond_key(
            keys[1],
            [literal!(entry(b":status", b"200"))],
            Boundary::More,
        )
        .expect("response head");
    let mut open = storage::Shared::try_copy(&[b'x'; 1_000]).expect("response owner");
    assert!(matches!(
        Writer::try_parts(conn.egress(), keys[1], &[], &mut open, 0, Boundary::More),
        Ok(ControlFlow::Continue(1_000))
    ));
    assert_eq!(respond(&mut conn, keys[2], 1_000), 1_000);
    conn.egress().cancel(keys[1], ErrorCode::Cancel);
    let sends = drain(&mut conn);
    assert_eq!(sends.len(), 1);
    let seen = frames(&sends);
    assert!(
        !seen
            .iter()
            .any(|frame| frame.0 == Type::Data && frame.1 == 3),
        "reset stream keeps no DATA: {seen:?}"
    );
    let order: Vec<_> = seen
        .iter()
        .filter(|frame| frame.0 == Type::Data)
        .map(|frame| (frame.1, frame.2, frame.3))
        .collect();
    assert_eq!(order, [(1, 1_000, true), (5, 1_000, true)]);
    assert!(
        seen.iter()
            .any(|frame| frame.0 == Type::RstStream && frame.1 == 3)
    );
}

#[test]
fn retires_after_reuse() {
    use sark_core::life::mode::Disabled;
    use sark_h2::conn::config::Config;

    let block = Fields::new(&GET).try_encode().expect("request block");
    for reset in [false, true] {
        let mut conn = Connection::<Plan>::with_config(Config {
            stream_capacity: 1,
            ..Config::default()
        })
        .expect("one stream");
        Session::new(&mut conn).try_prime().expect("preface");
        let credit = conn.state().flow().send_window();
        let old = open(&mut conn, 1)[0];
        assert_eq!(respond(&mut conn, old, 1_000), 1_000);
        Session::new(&mut conn)
            .assert_feed(Frame::new(3, &block).try_headers(Boundary::More, frame::Block::End));
        let Some(Event::Head { stream_id: key, .. }) =
            Session::new(&mut conn).try_event().expect("reuse")
        else {
            panic!("expected successor");
        };
        let window = conn
            .state()
            .streams()
            .record_at(key)
            .expect("stream")
            .send_window();
        assert_eq!(respond(&mut conn, key, 512), 512);
        if reset {
            Session::new(&mut conn).assert_feed(Control::new(1).try_reset(ErrorCode::Cancel));
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("late reset"),
                Some(Event::EgressRetired { write })
                    if write.stream_id == old && write.charge.logical == 1_000
            ));
            assert_eq!(
                conn.state().flow().send_window().value(),
                credit.value() - 512
            );
        }
        conn.egress().clear((), &mut Disabled(()));
        assert!(conn.state().flow().send_window() == credit);
        assert!(
            conn.state()
                .streams()
                .record_at(key)
                .expect("successor")
                .send_window()
                == window
        );
    }
}

#[test]
fn goaway_follows_data() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let keys = open(&mut conn, 3);
    assert_eq!(respond(&mut conn, keys[0], 1_000), 1_000);
    assert_eq!(respond(&mut conn, keys[1], 1_000), 1_000);
    conn.goaway(ErrorCode::NoError);
    let sends = drain(&mut conn);
    assert_eq!(sends.len(), 1);
    assert_eq!(
        frames(&sends)
            .iter()
            .map(|frame| (frame.0, frame.1))
            .collect::<Vec<_>>(),
        [
            (Type::Headers, 1),
            (Type::Data, 1),
            (Type::Headers, 3),
            (Type::Data, 3),
            (Type::GoAway, 0),
        ]
    );
}
