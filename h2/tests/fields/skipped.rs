use crate::common::protocol::{Session, rules::Stable, session::Frame};
use sark_core::http::field::metadata::block::Plan;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        config::{Config, Settings, Validated},
        event::Event,
        machine::Connection,
    },
    frame::{Block, numbers::ErrorCode, payload::Payload},
};

type Conn = Connection<'static, Plan, Stable>;

const HEAD: &[u8] = &[0x82, 0x86, 0x84];

fn open(config: Config) -> Conn {
    let mut conn: Conn = Validated::new(config)
        .expect("configuration")
        .open()
        .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    conn
}

fn literal(prefix: u8, name: &[u8], value: &[u8]) -> Vec<u8> {
    let mut field = vec![prefix, name.len() as u8];
    field.extend_from_slice(name);
    field.push(value.len() as u8);
    field.extend_from_slice(value);
    field
}

fn request(conn: &mut Conn, stream: u32, parts: &[&[u8]]) -> Option<Option<Vec<u8>>> {
    Session::new(conn)
        .try_feed(Frame::new(stream, &parts.concat()).try_headers(Boundary::End, Block::End))
        .expect("HEADERS");
    match Session::new(conn).try_event().expect("decode input") {
        Some(Event::Head { head, .. }) => {
            let (fields, (_, name), _) = head.into_parts();
            Some(
                name.and_then(|range| fields.as_bytes().get(range))
                    .map(<[u8]>::to_vec),
            )
        }
        Some(_) => panic!("unexpected event"),
        None => None,
    }
}

fn resets(conn: &Conn) -> Vec<(u32, ErrorCode)> {
    let mut resets = Vec::new();
    let mut out = conn.protocol().output().0;
    while !out.is_empty() {
        let (frame, consumed) = Payload::parse(out).expect("output frame");
        if let Payload::RstStream(reset) = frame {
            resets.push((reset.stream_id().into_u32(), reset.error()));
        }
        out = &out[consumed..];
    }
    resets
}

#[test]
fn enters_table() {
    let mut conn = open(Config::default());
    let kept = Some(Some(b"v".to_vec()));
    let skipped = literal(0x40, b"x-skip", b"1");
    let named = literal(0x40, b"x-name", b"v");
    assert_eq!(request(&mut conn, 1, &[HEAD, &skipped, &named]), kept);
    assert_eq!(request(&mut conn, 3, &[HEAD, &[0xbf, 0xbe]]), kept);
    assert_eq!(request(&mut conn, 5, &[HEAD, &[0xbf]]), Some(None));
    let renamed = [0x7f, 0x00, 0x01, b'2'];
    assert_eq!(request(&mut conn, 7, &[HEAD, &renamed]), Some(None));
    assert_eq!(request(&mut conn, 9, &[HEAD, &[0xbf]]), kept);
    assert_eq!(request(&mut conn, 11, &[HEAD, &[0xbe]]), Some(None));
    assert!(resets(&conn).is_empty());
}

#[test]
fn applies_resize() {
    let mut conn = open(Config::default());
    let skipped = literal(0x40, b"x-skip", b"1");
    assert_eq!(
        request(&mut conn, 1, &[&[0x20], HEAD, &skipped]),
        Some(None)
    );
    let fed = Session::new(&mut conn)
        .try_feed(Frame::new(3, &[0x82, 0x86, 0x84, 0xbe]).try_headers(Boundary::End, Block::End));
    assert!(fed.is_err() || Session::new(&mut conn).try_event().is_err());
}

#[test]
fn fills_list() {
    let mut conn = open(Config {
        local_settings: Settings {
            max_header_list_size: Some(160),
            ..Settings::DEFAULT
        },
        ..Config::default()
    });
    assert_eq!(request(&mut conn, 1, &[HEAD]), Some(None));
    let plain = literal(0x00, b"x-skip", b"1");
    assert_eq!(request(&mut conn, 3, &[HEAD, &plain]), None);
    let indexed = literal(0x40, b"x-skip", b"1");
    assert_eq!(request(&mut conn, 5, &[HEAD, &indexed]), None);
    assert_eq!(request(&mut conn, 7, &[HEAD, &[0xbe]]), None);
    assert_eq!(request(&mut conn, 9, &[HEAD]), Some(None));
    assert_eq!(
        resets(&conn),
        [3, 5, 7].map(|stream| (stream, ErrorCode::ProtocolError))
    );
}

#[test]
fn keeps_rules() {
    let skipped = literal(0x00, b"x-skip", b"1");
    let upper = literal(0x00, b"X-Skip", b"1");
    let hop = literal(0x00, b"connection", b"close");
    let coding = literal(0x00, b"te", b"gzip");
    let empty = literal(0x00, b"content-length", b"0");
    let one = literal(0x00, b"content-length", b"1");
    let rejected: [&[&[u8]]; 6] = [
        &[&[0x82, 0x86], &skipped, &[0x84]],
        &[&[0x82, 0x86, 0x86, 0x84]],
        &[HEAD, &upper],
        &[HEAD, &hop],
        &[HEAD, &coding],
        &[HEAD, &empty, &one],
    ];
    let mut conn = open(Config::default());
    let mut expected = Vec::new();
    for (index, parts) in rejected.into_iter().enumerate() {
        let stream = index as u32 * 2 + 1;
        assert_eq!(request(&mut conn, stream, parts), None);
        expected.push((stream, ErrorCode::ProtocolError));
    }
    let trailers = literal(0x00, b"te", b"trailers");
    assert_eq!(request(&mut conn, 13, &[HEAD, &trailers]), Some(None));
    assert_eq!(resets(&conn), expected);
}
