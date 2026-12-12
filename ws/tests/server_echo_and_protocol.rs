use dope_test::alloc::Tracker;
use sark_ws::server::Session;
pub mod common;

use o3::buffer::{resident, segments, storage, write};
use sark_core::duplex::machine;
use std::cell::Cell;

use crate::common::{Echo, protocol::Payload as _};

#[test]
fn keeps_admitted_prefix() {
    use common::app::Limited;
    use sark_core::duplex::{Directive, Session as _};
    use sark_ws::server::Error;
    use write::Sink as _;

    for room in [0, 160] {
        let mut session = Session::new(Limited(Cell::new(None)), 32, 32);
        let wire = b"x".try_masked(1, true).expect("frame");
        let input = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            storage::Shared::try_copy(&wire).expect("owner"),
        ))
        .expect("nonempty frame");
        let mut bytes = [0; 161];
        let mut writer = write::raw::Slice::new(&mut bytes[..1 + room]);
        writer.write_byte(b'!').expect("previous output");
        let mut pending = None;
        let end = session.receive(input, writer.reborrow(), &mut Vec::new(), &mut pending);
        assert!(matches!(end, Directive::FinishSession));
        assert!(matches!(
            session.handler().0.take(),
            Some(Error::Capacity(error))
                if matches!(error.into_parts(), (need, 0) if need.get() == 3)
        ));
        assert_eq!(pending.is_some(), room == 0);
        let mut output = writer.into_mut().to_vec();
        if let Some(owner) = pending {
            for chunk in &owner {
                output.extend_from_slice(chunk);
            }
        }
        assert_eq!(output, b"!\x81\x02ok");
    }
}

#[test]
fn single_response_budget() {
    use common::app::Reply;
    use sark_core::duplex::{Directive, Session as _};
    use sark_ws::server::Error;
    use std::marker::PhantomPinned;

    let wire = b"ping".try_masked(1, true).expect("frame");
    let long = "x".repeat(126);
    for text in ["x", &long] {
        let failure = Cell::new(None);
        let failed = |error| failure.set(Some(error));
        let mut session = Session::new(
            Reply {
                text,
                failed: &failed,
                _pin: PhantomPinned,
            },
            32,
            32,
        );
        let input = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            storage::Shared::try_copy(&wire).expect("owner"),
        ))
        .expect("frame");
        let mut bytes = [0; 160];
        let mut writer = write::raw::Slice::new(&mut bytes);
        let end = session.receive(input, writer.reborrow(), &mut Vec::new(), &mut None);
        if text.len() == 1 {
            assert!(matches!(end, Directive::Wait));
            assert_eq!(writer.into_mut(), b"\x81\x01x");
            assert!(failure.take().is_none());
        } else {
            assert!(matches!(end, Directive::FinishSession));
            assert!(writer.is_empty());
            assert!(matches!(failure.take(), Some(Error::Capacity(error))
                if matches!(error.into_parts(), (need, 6) if need.get() == 130)));
        }
    }
}

#[test]
fn rejects_short_opening() {
    use sark_ws::server::Response;
    use write::Sink as _;

    let mut bytes = [0xa5; 129];
    let mut writer = write::raw::Slice::new(&mut bytes);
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
        let calls = Cell::new(0);
        let echo = Echo {
            calls: &calls,
            repeat: None,
            activity: &|_| {},
            failed: &|error| panic!("session failure: {error:?}"),
        };
        let mut session = machine::Machine::new(Session::new(echo, 1024, 1024));
        let mut scratch = Vec::new();
        if eof {
            let mut bytes = [];
            let mut writer = write::raw::Slice::new(&mut bytes);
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
        let mut input = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            storage::Shared::try_copy(&first).expect("first owner"),
        ));
        segments::raw::Data::try_extend(
            &mut input,
            segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(&tail[1..]).expect("tail owner"),
            ))
            .expect("nonempty tail frame"),
        )
        .expect("segmented input");
        let machine::Access::Vacant(slot) = session.input() else {
            panic!("initial input slot");
        };
        slot.commit(input.expect("nonempty input"));
        let mut output = Vec::new();
        let mut deferred = false;
        let mut owned = 0;
        for _ in 0..8 {
            let mut prefix = [0; 160];
            let mut writer = write::raw::Slice::new(&mut prefix);
            let Ok(Some(mut emit)) = session.prepare(writer.stage(), &mut scratch) else {
                panic!("output admission");
            };
            let body = if !deferred && emit.output().is_some() {
                assert_eq!(calls.get(), 1);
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
                    assert_eq!(calls.get(), owned + 1);
                }
                emit.commit();
                body
            };
            output.extend_from_slice(writer.into_mut());
            if let Some(body) = body {
                owned += 1;
                for chunk in &body {
                    output.extend_from_slice(chunk);
                }
                if eof && owned == 2 {
                    assert!(matches!(session.progress(), machine::Progress::Finished));
                }
            }
            if matches!(session.progress(), machine::Progress::Finished) {
                break;
            }
        }
        let mut expected = b"\x82\x7e\x01\x00".to_vec();
        expected.extend_from_slice(&[b'x'; 256]);
        if eof {
            expected.extend_from_slice(b"\x82\x7e\x01\x00");
            expected.extend_from_slice(&[b'y'; 256]);
        } else {
            expected.extend_from_slice(b"\x81\x03end\x88\x02\x03\xe8");
        }
        assert_eq!(output, expected);
        assert_eq!(calls.get(), 2);
        assert!(deferred);
        assert!(matches!(session.progress(), machine::Progress::Finished));
    }
}

#[test]
fn defers_final_fragment() {
    let calls = Cell::new(0);
    let echo = Echo {
        calls: &calls,
        repeat: None,
        activity: &|_| {},
        failed: &|error| panic!("session failure: {error:?}"),
    };
    let mut session = machine::Machine::new(Session::new(echo, 1024, 1024));
    let mut wire = b"x".try_masked(0x2, true).expect("first message");
    wire.extend([b'a'; 16].try_masked(0x2, false).expect("fragment"));
    wire.extend([b'b'; 48].try_masked(0x0, true).expect("final fragment"));
    let machine::Access::Vacant(slot) = session.input() else {
        panic!("initial input slot");
    };
    slot.commit(
        segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            storage::Shared::try_copy(&wire).expect("input"),
        ))
        .expect("nonempty input"),
    );
    let mut scratch = Vec::new();
    let mut output = Vec::new();
    for pass in 0..2 {
        let mut prefix = [0; 160];
        let mut writer = write::raw::Slice::new(&mut prefix);
        let Ok(Some(mut emit)) = session.prepare(writer.stage(), &mut scratch) else {
            panic!("output admission");
        };
        let body = emit.output().take();
        emit.commit();
        output.extend_from_slice(writer.into_mut());
        if let Some(body) = body {
            for chunk in &body {
                output.extend_from_slice(chunk);
            }
        }
        assert_eq!(calls.get(), pass + 1);
    }
    let mut expected = b"\x82\x01x\x82\x40".to_vec();
    expected.extend([b'a'; 16]);
    expected.extend([b'b'; 48]);
    assert_eq!(output, expected);
}

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
