use crate::common::protocol::Session;
use crate::common::protocol::session::Frame;
use sark_core::http::field::metadata::{block::Plan, map::record::Entry};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::event::Event,
    frame::{Block, numbers::ErrorCode, payload::Payload},
};

use crate::common::hpack::GET;

const LATEST: &[u8] = &[0x82, 0x86, 0x84, 0xbe];

fn check_blocks(blocks: &[&[u8]], accepted: &[Option<Entry<'_>>]) {
    let mut conn = Session::<Plan>::try_connect().expect("connection");
    let rejected = blocks.len() - accepted.len();
    for (index, block) in blocks.iter().enumerate() {
        let stream = index as u32 * 2 + 1;
        Session::new(&mut conn)
            .assert_feed(Frame::new(stream, block).try_headers(Boundary::End, Block::End));
        let event = Session::new(&mut conn).try_event().expect("decode input");
        if index < rejected {
            assert!(event.is_none());
            continue;
        }
        let Some(Event::Head { head, .. }) = event else {
            panic!("missing head");
        };
        let (fields, _, _) = head.into_parts();
        let expected = GET[..3].iter().copied().chain(accepted[index - rejected]);
        assert!(fields.iter().eq(expected), "stream {stream}");
    }
    let mut resets = 0;
    let mut out = conn.protocol().output().0;
    while !out.is_empty() {
        let (frame, consumed) = Payload::parse(out).expect("output frame");
        if let Payload::RstStream(reset) = frame {
            assert_eq!(reset.stream_id().into_u32(), 2 * resets + 1);
            assert_eq!(reset.error(), ErrorCode::ProtocolError);
            resets += 1;
        }
        out = &out[consumed..];
    }
    assert_eq!(resets as usize, rejected);
}

#[test]
fn repeats_indexed_block() {
    let a = Some(Entry::new(b"aaa", b"AAA"));
    let b = Some(Entry::new(b"bbb", b"BBB"));
    check_blocks(
        &[
            b"\x82\x86\x84\x40\x03aaa\x03AAA",
            LATEST,
            LATEST,
            LATEST,
            b"\x82\x86\x84\x40\x03bbb\x03BBB",
            LATEST,
            LATEST,
            &[0x82, 0x86, 0x84, 0xbf],
            &[0x3f, 0x09, 0x82, 0x86, 0x84],
            LATEST,
            LATEST,
        ],
        &[a, a, a, a, b, b, b, a, None, b, b],
    );
}

#[test]
fn rejects_late_pseudo() {
    check_blocks(
        &[
            b"\x82\x86\x40\x03aaa\x01x\x84",
            &[0x82, 0x86, 0xbe, 0x84],
            LATEST,
        ],
        &[Some(Entry::new(b"aaa", b"x"))],
    );
}

#[test]
fn rejects_duplicate_pseudo() {
    check_blocks(
        &[
            &[0x82, 0x82, 0x86, 0x84],
            &[0x82, 0x86, 0x84, 0x84],
            &[0x82, 0x86, 0x86, 0x84],
            &[0x82, 0x86, 0x84, 0x41, 0x01, b'x', 0xbe],
            &[0x82, 0x86, 0x84, 0xbe, 0xbe],
        ],
        &[],
    );
}

#[test]
fn rejects_invalid_names() {
    check_blocks(
        &[
            b"\x82\x86\x84\x00\x03Aaa\x01x",
            b"\x82\x86\x84\x40\x03aaA\x01x",
            LATEST,
            LATEST,
            b"\x82\x86\x84\x40\x03aaa\x01x",
            LATEST,
        ],
        &[Some(Entry::new(b"aaa", b"x")); 2],
    );
    let names: [&[u8]; 5] = [
        b"connection",
        b"keep-alive",
        b"proxy-connection",
        b"transfer-encoding",
        b"upgrade",
    ];
    for name in names {
        let [plain, indexed] = [0x00, 0x40].map(|prefix| {
            let mut block = vec![0x82, 0x86, 0x84, prefix, name.len() as u8];
            block.extend_from_slice(name);
            block.extend_from_slice(&[0x01, b'x']);
            block
        });
        check_blocks(
            &[&plain, &indexed, LATEST, LATEST, &[0x82, 0x86, 0x84]],
            &[None],
        );
    }
}
