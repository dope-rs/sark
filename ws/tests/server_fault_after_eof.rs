use std::cell::Cell;

use dope_test::alloc::Tracker;
use o3::buffer::{resident, segments, storage, write};
use sark_core::duplex::{Directive, Session as _};
use sark_ws::{fragment::Utf8, inbound, server};

pub mod common;

use common::{Echo, protocol::Payload as _};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn fault_precedes_close() {
    let fault = inbound::Fault::CloseText(Utf8 {
        valid: 0,
        error: Some(1),
    });
    let wire = [3, 232, 0xff].try_masked(0x8, true).expect("close");
    for (retry, split) in [(false, 0), (true, 0), (true, 1)] {
        let calls = Cell::new(0);
        let failure = Cell::new(None);
        let sink = Echo {
            calls: &calls,
            repeat: None,
            activity: &|_| {},
            failed: &|error| {
                let server::Error::Frame(error) = error else {
                    panic!("original frame fault: {error:?}");
                };
                assert_eq!(failure.replace(Some(error)), None);
            },
        };
        let mut session = server::Session::new(sink, 1024, 1024);
        let mut scratch = Vec::new();
        let mut bytes = [0; 3];
        let mut output = write::raw::Slice::new(&mut bytes);
        for chunk in [&wire[..split], &wire[split..]] {
            let input = storage::Shared::try_copy(chunk).expect("frame owner");
            if let Some(input) =
                segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(input))
            {
                let _ = session.receive(input, output.reborrow(), &mut scratch, &mut None);
            }
        }
        assert!(output.is_empty());
        assert_eq!(failure.get(), Some(fault));
        if retry {
            let mut output = [0; 4];
            let mut writer = write::raw::Slice::new(&mut output);
            let _ = session.activate(writer.reborrow(), &mut scratch, &mut None);
            assert_eq!(writer.len(), 4);
            assert_eq!(output, [0x88, 0x02, 0x03, 0xef]);
        }
        drop(session);
    }
}

#[test]
fn overflow_survives_eof() {
    const ROOM: usize = 16 * 1024 * 1024 + 64 * 1024;
    let calls = Cell::new(0);
    let failure = Cell::new(None);
    let payload = vec![0xa7; 4096];
    let sink = Echo {
        calls: &calls,
        repeat: Some(&payload),
        activity: &|_| {},
        failed: &|error| assert!(failure.replace(Some(error)).is_none(), "failure once"),
    };
    let mut session = server::Session::new(sink, ROOM, ROOM);
    let mut scratch = Vec::new();
    let mut pending = None;
    let mut input = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
        storage::Shared::try_copy(&b"start".try_masked(0x2, true).expect("request"))
            .expect("request owner"),
    ));
    for length in [ROOM, 1] {
        segments::raw::Data::try_extend(
            &mut input,
            segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(&vec![0; length]).expect("overflow owner"),
            ))
            .expect("nonempty overflow"),
        )
        .expect("segmented input");
    }
    let mut bytes = [0; 4];
    let mut output = write::raw::Slice::new(&mut bytes);
    let next = session.receive(
        input.expect("nonempty input"),
        output.reborrow(),
        &mut scratch,
        &mut pending,
    );
    assert!(matches!(next, Directive::Activate));
    assert!(output.is_empty());
    assert_eq!(calls.get(), 1);
    assert!(pending.take().is_some());
    let error = match failure.take() {
        Some(server::Error::Capacity(error)) => error,
        error => panic!("exact accumulator overflow: {error:?}"),
    };
    let (required, capacity) = error.into_parts();
    assert_eq!(required.get(), capacity + 1);
    let next = session.finish(output.reborrow(), &mut scratch, &mut pending);
    assert!(matches!(next, Directive::FinishSession));
    assert!(pending.is_none());
    assert_eq!(output.into_mut(), [0x88, 0x02, 0x03, 0xf1]);
}
