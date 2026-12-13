use std::num::NonZero;

use crate::common::{
    capacity::Fragments,
    hpack::{
        Fields, GET,
        stream::{Prime, WIDE_INDEXED},
    },
    protocol::{Session, rules::Stable, session::Frame},
};
use sark_core::http::field::metadata::{block, map::record::Entry, section::storage::Tag};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        config::{Config, Validated},
        event::Event,
        machine::Connection,
    },
    frame::Block,
    hpack::encode::Encoder,
    stream::Id,
};

#[test]
fn retained_headers() {
    let plan = Validated::new(Config::default()).expect("server configuration");
    let scheme = Entry::new(b":scheme", b"https");
    let host = Entry::new(b":authority", b"example.test");
    for (path, name, split, turnover) in [
        (
            b"/first".as_slice(),
            b"first-owner".as_slice(),
            false,
            Some(("churn", 95, 32)),
        ),
        (
            b"/fragmented/indexed/final-owner",
            b"stable-indexed-owner",
            true,
            Some(("turnover", 71, 48)),
        ),
        (
            b"/fragmented/direct/value",
            b"stable-fragment-owner",
            true,
            None,
        ),
    ] {
        let route = Entry::new(b":path", path);
        let user = Entry::new(b"x-name", name);
        let (block, frames) = if let Some((prefix, count, width)) = turnover {
            let mut encoder = Encoder::try_new(4096).expect("HPACK table");
            let first = Fields::new(&[GET[0], scheme, host, route, user])
                .try_with(&mut encoder)
                .expect("first block");
            let mut frames = Vec::with_capacity(count as usize);
            let paths = "p".repeat(width);
            let names = "n".repeat(width);
            for index in 1..=count {
                let path = format!("/{prefix}/{index:03}/{paths}");
                let name = format!("owner-{index:03}-{names}");
                let next = Fields::new(&[
                    GET[0],
                    scheme,
                    host,
                    Entry::new(b":path", path.as_bytes()),
                    Entry::new(b"x-name", name.as_bytes()),
                ])
                .try_with(&mut encoder)
                .expect("churn");
                frames.push(
                    Frame::new(1 + index * 2, &next)
                        .try_headers(Boundary::End, Block::End)
                        .expect("churn HEADERS"),
                );
            }
            (first, frames)
        } else {
            let first = Fields::new(&[
                GET[0],
                scheme,
                Entry::new(b":authority", b"[2001:db8::1]:00443"),
                route,
                Entry::new(b"host", b"[2001:0DB8:0:0:0:0:0:1]"),
                user,
            ])
            .try_never()
            .expect("never indexed");
            (first, Vec::new())
        };
        let cuts = if split {
            1..=block.len() - 1
        } else {
            block.len()..=block.len()
        };
        for cut in cuts {
            let mut conn: Connection<block::Plan, Stable> = plan.open().expect("server");
            Session::new(&mut conn).try_prime().expect("preface");
            let (start, rest) = block.split_at(cut);
            let chain = if rest.is_empty() {
                Block::End
            } else {
                Block::More
            };
            Session::new(&mut conn)
                .assert_feed(Frame::new(1, start).try_headers(Boundary::End, chain));
            if !rest.is_empty() {
                assert!(conn.next_event().is_none(), "cut {cut}");
                Session::new(&mut conn).assert_feed(Frame::new(1, rest).try_continue(Block::End));
            }
            let Some(Event::Head { head, .. }) =
                Session::new(&mut conn).try_event().expect("decode")
            else {
                panic!("missing retained head at cut {cut}");
            };
            let (headers, (path_at, name_at), _) = head.into_parts();
            for frame in &frames {
                let _ = conn.ingress().ingest(frame).expect("churn input");
                assert!(matches!(
                    Session::new(&mut conn).try_event(),
                    Ok(Some(Event::Head { .. }))
                ));
            }
            let bytes = headers.as_bytes();
            assert_eq!(path_at.map(|range| &bytes[range]), Some(path));
            assert_eq!(name_at.map(|range| &bytes[range]), Some(name));
            Stable::try_check(&headers, &[(Tag::PATH, path), (Tag::USER, name)])
                .expect("retained fields");
        }
    }
}

#[test]
fn keeps_connect_authority() {
    let mut conn = Connection::<block::Plan, Stable>::try_new().expect("server");
    Session::new(&mut conn).try_prime().expect("preface");
    let target = b"origin.example:443";
    let block = Fields::new(&[
        Entry::new(b":method", b"CONNECT"),
        Entry::new(b":authority", target),
    ])
    .try_encode()
    .expect("CONNECT");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::More, Block::End));
    let Some(Event::Head { head, .. }) = Session::new(&mut conn).try_event().expect("decode")
    else {
        panic!("missing CONNECT");
    };
    let (headers, _, control) = head.into_parts();
    assert!(control.form() == block::Form::Connect);
    Stable::try_check(&headers, &[(Tag::AUTHORITY, target)]).expect("authority");
}

#[test]
fn retains_split_integer() {
    let mut conn = Connection::<block::Plan, Stable>::try_new().expect("server");
    Session::new(&mut conn).try_prime().expect("preface");
    let mut encoder = Encoder::try_new(4096).expect("encoder");
    let (warm, indexed) = encoder.try_wide().expect("HPACK wide index");
    assert_eq!(&indexed[indexed.len() - 2..], &[0xff, 0x00]);
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &warm).try_headers(Boundary::End, Block::End));
    assert!(matches!(
        Session::new(&mut conn).try_event(),
        Ok(Some(Event::Head { .. }))
    ));
    for (stream, chunk) in [(3, indexed.len()), (5, indexed.len() - 1)] {
        for wire in Fragments::new(Id::new(stream).expect("stream"), Boundary::End, &indexed)
            .try_split(NonZero::new(chunk).expect("chunk"))
            .expect("frames")
        {
            let _ = conn.ingress().ingest(&wire).expect("complete integer");
        }
        let Some(Event::Head { head, .. }) = Session::new(&mut conn).try_event().expect("decode")
        else {
            panic!("missing retained head");
        };
        Stable::try_check(
            &head.into_parts().0,
            &[(Tag::PATH, GET[2].value), (Tag::USER, WIDE_INDEXED.value)],
        )
        .expect("wide index");
    }
}
