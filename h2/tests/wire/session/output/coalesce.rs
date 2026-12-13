use common::{
    headers::entry,
    hpack::{Fields, GET},
    protocol::{Session, conn::Control, session::Frame},
};
use o3::buffer::storage;
use o3::depot::arena::slab;
use sark_core::{http::field::metadata::block::Plan, literal};
use sark_core::{
    life::{mode::Disabled, owners},
    manifold::{client::io, stream::Boundary},
};
use sark_h2::{
    conn::{
        Error,
        config::Config,
        event::Event,
        machine::{Connection, streams::Writer},
    },
    frame::{
        self,
        layout::Header,
        numbers::{ErrorCode, Type},
    },
    stream,
};
use std::{array, iter, ops::ControlFlow};

use crate::common;

type Key = slab::raw::Packed<stream::Id, stream::Issuer>;

const SEND: usize = 16_384;
const BODY: &[u8] = &[b'x'; SEND];

fn assert_requests<const N: usize>(conn: &mut Connection<'_, Plan>) -> [Key; N] {
    let block = Fields::new(&GET).try_encode().expect("GET");
    let keys = array::from_fn(|i| {
        let frame = Frame::new(2 * i as u32 + 1, &block);
        frame.try_accept(conn, Boundary::End).expect("request")
    });
    conn.consume(usize::MAX);
    keys
}

fn assert_body(conn: &mut Connection<'_, Plan>, key: Key, bytes: &[u8], end: Boundary) {
    conn.egress()
        .respond_key(key, [literal!(entry(b":status", b"200"))], Boundary::More)
        .expect("response head");
    let mut payload = storage::Shared::try_copy(bytes).expect("body");
    let sent = Writer::try_parts(conn.egress(), key, &[], &mut payload, 0, end);
    assert!(matches!(sent, Ok(ControlFlow::Continue(n)) if n == bytes.len()));
}

fn drain(conn: &mut Connection<'_, Plan>) -> (Vec<u8>, Vec<usize>) {
    let mut wire = Vec::with_capacity(conn.protocol().queued());
    let mut ends = Vec::new();
    let mut buffer = [0; SEND];
    loop {
        match conn.take_write(&mut buffer).expect("one send") {
            io::Output::Buffered(0) => return (wire, ends),
            io::Output::Buffered(len) => wire.extend_from_slice(&buffer[..len]),
            io::Output::Split {
                prefix_len: used,
                body,
            } => {
                wire.extend_from_slice(&buffer[..used]);
                for part in &body {
                    wire.extend_from_slice(part);
                }
            }
        }
        ends.push(wire.len());
    }
}

fn frames(mut wire: &[u8]) -> impl Iterator<Item = (Type, u32, usize, bool)> {
    iter::from_fn(move || {
        if wire.is_empty() {
            return None;
        }
        let head = Header::parse(wire).expect("frame header");
        let length = head.length.into_usize();
        wire = &wire[frame::HEADER_LEN + length..];
        Some((
            head.kind,
            head.stream_id.into_u32(),
            length,
            head.flags.0 & 1 == 1,
        ))
    })
}

fn assert_batch<const N: usize>(sizes: [usize; N], expected: &[usize]) {
    let mut conn = Session::<Plan>::try_connect().expect("server");
    let keys = assert_requests::<N>(&mut conn);
    for (key, size) in keys.into_iter().zip(sizes) {
        assert_body(&mut conn, key, &BODY[..size], Boundary::End);
    }
    let (wire, ends) = drain(&mut conn);
    assert_eq!(ends, expected);
    let mut seen = frames(&wire);
    for (i, size) in sizes.into_iter().enumerate() {
        let id = 2 * i as u32 + 1;
        assert_eq!(seen.next(), Some((Type::Headers, id, 1, false)));
        assert_eq!(seen.next(), Some((Type::Data, id, size, true)));
    }
    assert_eq!(seen.next(), None);
}

#[test]
fn queued_responses() {
    assert_batch([1_000; 4], &[4_076]);
    assert_batch([1_000, 16_000, 1_000], &[17_038, 18_057]);
}

#[test]
fn retries_inline_suffix() {
    use common::protocol::conn::Controls;
    use o3::buffer::write::Sink as _;
    use sark_h2::{conn::DataBlock, frame::numbers::SettingId, server::response::Pending};

    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let window = SettingId::InitialWindowSize as u16;
    Session::new(&mut conn)
        .assert_feed(Controls::new(frame::Ack::Required).try_settings(&[(window, 1)]));
    Session::new(&mut conn).try_drain().expect("stream credit");
    let key = Frame::try_body(&mut conn).expect("response head");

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
    let (wire, _) = drain(&mut conn);
    assert_eq!(
        wire.split_at(first.len()),
        (first.as_slice(), last.as_slice())
    );
}

#[test]
fn gathers_cut_body() {
    use o3::buffer::{pool, resident, segments, storage::NonEmpty};
    use sark_h2::server::response;

    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let key = Frame::try_body(&mut conn).expect("response head");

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
fn window_bounds_data() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let keys = assert_requests::<40>(&mut conn);
    let mut granted = 0;
    let mut blocked = None;
    for (index, &key) in keys.iter().enumerate() {
        conn.egress()
            .respond_key(key, [literal!(entry(b":status", b"200"))], Boundary::More)
            .expect("response head");
        let mut payload = storage::Shared::try_copy(&BODY[..2_000]).expect("response owner");
        let sent = Writer::try_parts(conn.egress(), key, &[], &mut payload, 0, Boundary::End)
            .expect("DATA");
        if let ControlFlow::Continue(written) = sent {
            granted += written;
            if written == 2_000 {
                continue;
            }
        }
        blocked = Some((index, payload));
        break;
    }
    let (index, mut payload) = blocked.expect("connection window ends the batch");
    assert_eq!(granted, 65_535);
    let (before, ends) = drain(&mut conn);
    let data: usize = frames(&before)
        .filter(|frame| frame.0 == Type::Data)
        .map(|frame| frame.2)
        .sum();
    assert_eq!(data, 65_535);
    assert!(ends.len() <= 65_535usize.div_ceil(SEND - 2_100) + 1);

    Session::new(&mut conn).assert_feed(Control::new(0).try_window(1_000));
    Session::new(&mut conn).try_drain().expect("window update");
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
    let (after, ends) = drain(&mut conn);
    assert_eq!(ends.len(), 1);
    assert!(frames(&after).eq([(Type::Data, 2 * index as u32 + 1, sent, sent == rest)]));
}

#[test]
fn reset_drops_body() {
    let mut conn = Session::<Plan>::try_connect().expect("server");
    let [first, middle, last] = assert_requests(&mut conn);
    for (key, end) in [
        (first, Boundary::End),
        (middle, Boundary::More),
        (last, Boundary::End),
    ] {
        assert_body(&mut conn, key, &BODY[..1_000], end);
    }
    conn.egress().cancel(middle, ErrorCode::Cancel);
    let (wire, ends) = drain(&mut conn);
    assert_eq!(ends.len(), 1);
    let mut expected = [1, 5].into_iter();
    let mut reset = false;
    for (kind, id, size, end) in frames(&wire) {
        if kind == Type::Data {
            assert_eq!((Some(id), size, end), (expected.next(), 1_000, true));
        }
        reset |= kind == Type::RstStream && id == 3;
    }
    assert!(reset && expected.next().is_none());
}

#[test]
fn exact_writer() {
    let keys = assert_requests::<2>(&mut Session::<Plan>::try_connect().expect("peer"));
    let mut conn = Session::<Plan>::try_connect().expect("server");
    let block = Fields::new(&GET).try_encode().expect("request");
    let live = Frame::new(3, &block)
        .try_accept(&mut conn, Boundary::End)
        .expect("stream");
    assert_eq!(keys[0].position(), live.position());
    assert_eq!(keys[1].id(), live.id());
    for key in keys {
        assert!(matches!(
            Writer::new(conn.egress(), key),
            Err(Error::InactiveStream(rejected)) if rejected == key
        ));
    }
    assert_body(&mut conn, live, b"x", Boundary::End);
}

#[test]
fn retires_after_reuse() {
    let block = Fields::new(&GET).try_encode().expect("request block");
    for reset in [false, true] {
        let mut conn = Connection::<Plan>::with_config(Config {
            stream_capacity: 1,
            ..Config::default()
        })
        .expect("one stream");
        Session::new(&mut conn).try_prime().expect("preface");
        let credit = conn.state().flow().send_window();
        let old = Frame::new(1, &block)
            .try_accept(&mut conn, Boundary::End)
            .expect("request");
        conn.consume(usize::MAX);
        assert_body(&mut conn, old, &BODY[..1_000], Boundary::End);
        let key = Frame::new(3, &block)
            .try_accept(&mut conn, Boundary::More)
            .expect("request");
        let window = conn
            .state()
            .streams()
            .record_at(key)
            .expect("stream")
            .send_window();
        assert_body(&mut conn, key, &BODY[..512], Boundary::End);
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
    let [first, second, _] = assert_requests(&mut conn);
    for key in [first, second] {
        assert_body(&mut conn, key, &BODY[..1_000], Boundary::End);
    }
    conn.goaway(ErrorCode::NoError);
    let (wire, ends) = drain(&mut conn);
    assert_eq!(ends.len(), 1);
    assert!(frames(&wire).map(|(kind, id, ..)| (kind, id)).eq([
        (Type::Headers, 1),
        (Type::Data, 1),
        (Type::Headers, 3),
        (Type::Data, 3),
        (Type::GoAway, 0),
    ]));
}
