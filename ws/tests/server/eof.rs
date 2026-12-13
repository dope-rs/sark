use o3::buffer::{segments::raw::Data, write::raw::Slice};
use sark_core::manifold::duplex::{Directive, Session as _};
use sark_ws::{fragment::Utf8, inbound, server};

use crate::common::{Echo, protocol::Payload as _};

#[test]
fn fault_precedes_close() {
    let fault = inbound::Fault::CloseText(Utf8 {
        valid: 0,
        error: Some(1),
    });
    let wire = [3, 232, 0xff].try_masked(0x8, true).expect("close");
    for (retry, split) in [(false, 0), (true, 0), (true, 1)] {
        let sink = Echo::default();
        let mut session = server::Session::new(&sink, 1024, 1024);
        let mut scratch = Vec::new();
        let mut bytes = [0; 3];
        let mut output = Slice::new(&mut bytes);
        for chunk in [&wire[..split], &wire[split..]] {
            if let Some(input) = chunk.try_input().expect("frame owner") {
                let _ = session.receive(input, output.reborrow(), &mut scratch, &mut None);
            }
        }
        assert!(output.is_empty());
        assert!(matches!(sink.failure.take(), Some(server::Error::Frame(seen)) if seen == fault));
        if retry {
            let mut output = [0; 4];
            let mut writer = Slice::new(&mut output);
            let _ = session.activate(writer.reborrow(), &mut scratch, &mut None);
            assert_eq!(writer.len(), 4);
            assert_eq!(output, [0x88, 0x02, 0x03, 0xef]);
        }
        drop(session);
        assert_eq!(sink.faults.get(), 1);
    }
}

#[test]
fn overflow_survives_eof() {
    const ROOM: usize = 16 * 1024 * 1024 + 64 * 1024;
    let payload = vec![0xa7; 4096];
    let sink = Echo {
        repeat: Some(&payload),
        ..Echo::default()
    };
    let mut session = server::Session::new(&sink, ROOM, ROOM);
    let mut scratch = Vec::new();
    let mut pending = None;
    let wire = b"start".try_masked(0x2, true).expect("request");
    let mut input = wire.try_input().expect("request owner");
    for length in [ROOM, 1] {
        let tail = vec![0; length].try_input().expect("overflow owner");
        Data::try_extend(&mut input, tail.expect("nonempty")).expect("segmented input");
    }
    let mut bytes = [0; 4];
    let mut output = Slice::new(&mut bytes);
    let next = session.receive(
        input.expect("nonempty input"),
        output.reborrow(),
        &mut scratch,
        &mut pending,
    );
    assert!(matches!(next, Directive::Activate));
    assert!(output.is_empty());
    assert_eq!(sink.calls.get(), 1);
    assert!(pending.take().is_some());
    let error = match sink.failure.take() {
        Some(server::Error::Capacity(error)) => error,
        error => panic!("exact accumulator overflow: {error:?}"),
    };
    let (required, capacity) = error.into_parts();
    assert_eq!(required.get(), capacity + 1);
    let next = session.finish(output.reborrow(), &mut scratch, &mut pending);
    assert!(matches!(next, Directive::FinishSession));
    assert!(pending.is_none());
    assert_eq!(sink.faults.get(), 1);
    assert_eq!(output.into_mut(), [0x88, 0x02, 0x03, 0xf1]);
}
