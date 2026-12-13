use crate::common::{
    INITIAL_SETTINGS,
    hpack::{Fields, GET},
    protocol::Session,
};
use sark_core::http::{
    field::metadata::{block::Plan, map::record::Entry},
    preface::CLIENT,
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{event::Event, machine::Connection},
    frame::{
        Ack, Block,
        layout::Headers,
        numbers::Type,
        payload::{Continuation, Ping},
    },
    stream::Id,
};

fn assert_chunks(wire: &[u8], widths: impl IntoIterator<Item = usize>, kind: Type) {
    for width in widths {
        let mut server = Connection::<Plan>::try_new().expect("server");
        for part in wire.chunks(width) {
            let _ = server.ingress().ingest(part).expect("input");
        }
        let mut seen = 0;
        while let Some(event) = Session::new(&mut server).try_event().expect("event") {
            match (kind, event) {
                (Type::Headers, Event::Head { head, .. }) => {
                    assert_eq!(
                        head.fields().get(b"x-fragments"),
                        Some(b"retained".as_slice())
                    );
                }
                (Type::Ping, Event::Ping { opaque, .. }) => assert_eq!(opaque, [7; 8]),
                _ => continue,
            }
            seen += 1;
        }
        assert_eq!(seen, 1, "input chunk size {width}");
    }
}

#[test]
fn split_frames() {
    let block = Fields::new(&[
        GET[0],
        GET[1],
        GET[3],
        GET[2],
        Entry::new(b"x-fragments", b"retained"),
    ])
    .try_encode()
    .expect("HPACK");
    assert!(block.len() > 2);
    let mut wire = [CLIENT, INITIAL_SETTINGS].concat();
    let start = wire.len();
    let id = Id::FIRST_CLIENT;
    Headers::new(id, Boundary::End, Block::More, None, &block[..1])
        .expect("HEADERS")
        .encode(&mut wire)
        .expect("first part");
    let last = block.len() - 1;
    for (part, end) in [(&block[1..last], Block::More), (&block[last..], Block::End)] {
        Continuation::new(id, end, part)
            .expect("CONTINUATION")
            .encode(&mut wire)
            .expect("part");
    }
    assert_chunks(&wire, [1, 2, 3, 5, 8, 9, 13, 32, 128], Type::Headers);

    wire.truncate(start);
    wire.extend_from_slice(&[0, 0, 4, 254, 0, 0, 0, 0, 0, 1, 2, 3, 4]);
    Ping {
        ack: Ack::Required,
        opaque: [7; 8],
    }
    .encode(&mut wire)
    .expect("PING");
    assert_chunks(&wire, 1..=17, Type::Ping);
}
