use crate::common;

use std::{cell::Cell, convert::Infallible, iter};

use common::{Echo, protocol::Payload as _};
use o3::buffer::{
    segments::raw::Data,
    write::{Sink as _, raw::Slice},
};
use sark_core::manifold::duplex::{Directive, Session as _, machine};
use sark_ws::server::{Error, Response, Session};

fn check_output<'a>(
    mut expected: &'a [u8],
    direct: &[u8],
    body: Option<&Data<'_, (), Infallible>>,
) -> &'a [u8] {
    for chunk in iter::once(direct).chain(body.into_iter().flatten()) {
        expected = expected.strip_prefix(chunk).expect("unexpected output");
    }
    expected
}

#[test]
fn keeps_admitted_prefix() {
    use common::{
        app::Limited,
        upgrade::client::{ACCEPT, RESPONSE},
    };

    let wire = b"x".try_masked(1, true).expect("frame");
    for room in [0, 160] {
        let mut session = Session::standard(Limited(Cell::new(None)));
        let input = wire.try_input().expect("owner").expect("nonempty frame");
        let mut bytes = [0; RESPONSE.len() + 160];
        let mut writer = Slice::new(&mut bytes[..RESPONSE.len() + room]);
        Response::upgrade_into(writer.reborrow(), ACCEPT).expect("opening");
        let mut pending = None;
        let end = session.receive(input, writer.reborrow(), &mut Vec::new(), &mut pending);
        assert!(matches!(end, Directive::FinishSession));
        assert!(matches!(
            session.handler().0.take(),
            Some(Error::Capacity(error))
                if matches!(error.into_parts(), (need, 0) if need.get() == 3)
        ));
        assert_eq!(pending.is_some(), room == 0);
        let frames = writer
            .into_mut()
            .strip_prefix(RESPONSE)
            .expect("opening preserved");
        assert!(check_output(b"\x81\x02ok\x82\x01\xff", frames, pending.as_ref()).is_empty());
    }
}

#[test]
fn single_response_budget() {
    use common::app::Reply;
    use std::marker::PhantomPinned;

    let wire = b"ping".try_masked(1, true).expect("frame");
    let long = "x".repeat(126);
    for text in ["x", &long] {
        let mut session = Session::new(
            Reply {
                text,
                failed: Cell::new(None),
                _pin: PhantomPinned,
            },
            32,
            32,
        );
        let input = wire.try_input().expect("owner").expect("frame");
        let mut bytes = [0; 160];
        let mut writer = Slice::new(&mut bytes);
        let end = session.receive(input, writer.reborrow(), &mut Vec::new(), &mut None);
        let failure = session.handler().failed.take();
        if text.len() == 1 {
            assert!(matches!(end, Directive::Wait));
            assert_eq!(writer.into_mut(), b"\x81\x01x");
            assert!(failure.is_none());
        } else {
            assert!(matches!(end, Directive::FinishSession));
            assert!(writer.is_empty());
            assert!(matches!(failure, Some(Error::Capacity(error))
                if matches!(error.into_parts(), (need, 6) if need.get() == 130)));
        }
    }
}

#[test]
fn rejects_short_opening() {
    let mut bytes = [0xa5; 129];
    let mut writer = Slice::new(&mut bytes);
    writer.write_byte(b'!').expect("previous output");
    let Err(error) = Response::upgrade_into(writer.reborrow(), &[b'x'; 28]) else {
        panic!("one byte short");
    };
    let (required, room) = error.into_parts();
    assert_eq!((required.get(), room), (129, 128));
    assert_eq!(writer.into_mut(), b"!");
    assert_eq!(bytes[1..], [0xa5; 128]);
}

#[test]
fn retains_tail_and_output() {
    for eof in [false, true] {
        let echo = Echo::default();
        let mut session = machine::Machine::new(Session::new(&echo, 1024, 1024));
        let mut scratch = Vec::new();
        if eof {
            let mut bytes = [];
            let mut writer = Slice::new(&mut bytes);
            let Ok(Some(mut emit)) = session.prepare(writer.stage(), &mut scratch) else {
                panic!("initial activation");
            };
            assert!(emit.output().is_none(), "initial output");
            emit.commit();
        }
        let mut first = [b'x'; 256].try_masked(0x2, true).expect("first frame");
        let mut tail = if eof {
            [b'y'; 256].try_masked(0x2, true)
        } else {
            b"end".try_masked(0x1, true)
        }
        .expect("tail frame");
        if !eof {
            tail.extend(1000u16.to_be_bytes().try_masked(0x8, true).expect("close"));
        }
        first.push(tail[0]);
        let mut input = first.try_input().expect("first owner");
        let tail = tail[1..].try_input().expect("tail owner").expect("tail");
        Data::try_extend(&mut input, tail).expect("segmented input");
        let machine::Access::Vacant(slot) = session.input() else {
            panic!("initial input slot");
        };
        slot.commit(input.expect("nonempty input"));
        let header = b"\x82\x7e\x01\x00".as_slice();
        let expected = if eof {
            [header, &[b'x'; 256], header, &[b'y'; 256]].concat()
        } else {
            [header, &[b'x'; 256], b"\x81\x03end\x88\x02\x03\xe8"].concat()
        };
        let mut left = expected.as_slice();
        let mut deferred = false;
        let mut owned = 0;
        let mut finished = false;
        for _ in 0..8 {
            let mut prefix = [0; 160];
            let mut writer = Slice::new(&mut prefix);
            let Ok(Some(mut emit)) = session.prepare(writer.stage(), &mut scratch) else {
                panic!("output admission");
            };
            let body = if !deferred && emit.output().is_some() {
                assert_eq!(echo.calls.get(), 1);
                deferred = true;
                assert!(matches!(
                    emit.pending::<(), ()>(()),
                    machine::Transaction::Pending { .. }
                ));
                if eof {
                    session.finish().expect("input EOF");
                }
                None
            } else {
                let body = emit.output().take();
                if body.is_some() {
                    assert_eq!(echo.calls.get(), owned + 1);
                }
                emit.commit();
                body
            };
            left = check_output(left, writer.into_mut(), body.as_ref());
            owned += usize::from(body.is_some());
            finished = matches!(session.progress(), machine::Progress::Finished);
            if eof {
                assert_eq!(finished, owned == 2);
            }
            if finished {
                break;
            }
        }
        assert!(left.is_empty());
        assert_eq!(echo.calls.get(), 2);
        assert_eq!(echo.faults.get(), 0);
        assert!(deferred);
        assert!(finished);
    }
}

#[test]
fn defers_final_fragment() {
    let echo = Echo::default();
    let mut session = machine::Machine::new(Session::standard(&echo));
    let mut wire = b"x".try_masked(0x2, true).expect("first message");
    wire.extend([b'a'; 16].try_masked(0x2, false).expect("fragment"));
    wire.extend([b'b'; 48].try_masked(0x0, true).expect("final fragment"));
    let machine::Access::Vacant(slot) = session.input() else {
        panic!("initial input slot");
    };
    slot.commit(wire.try_input().expect("owner").expect("input"));
    let mut scratch = Vec::new();
    let expected = [b"\x82\x01x\x82\x40".as_slice(), &[b'a'; 16], &[b'b'; 48]].concat();
    let mut left = expected.as_slice();
    for pass in 0..2 {
        let mut prefix = [0; 160];
        let mut writer = Slice::new(&mut prefix);
        let Ok(Some(mut emit)) = session.prepare(writer.stage(), &mut scratch) else {
            panic!("output admission");
        };
        let body = emit.output().take();
        emit.commit();
        left = check_output(left, writer.into_mut(), body.as_ref());
        assert_eq!(echo.calls.get(), pass + 1);
    }
    assert!(left.is_empty());
    assert_eq!(echo.faults.get(), 0);
}
