use std::{cell::Cell, collections::VecDeque, ops::ControlFlow};

use o3::buffer::{
    resident,
    segments::raw::Data,
    storage::{AllocError, Shared},
    write::{Sink as _, raw::Slice},
};
pub mod common;
use sark_core::{
    duplex::{input, machine},
    manifold::stream::Boundary,
};

use crate::common::duplex::*;

#[test]
fn orders_input_and_fin() {
    let events = Cell::new(Vec::new());
    let mut input = input::State::open(Session(&events), Buf(VecDeque::new()));

    input.push(b"first", Boundary::More).expect("first input");
    let full = b"refused";
    assert!(matches!(
        input.push(full, Boundary::End),
        Err(input::PushError::Buffer(rejected))
            if rejected.value().as_ptr() == full.as_ptr() && matches!(rejected.error(), AllocError::Capacity(_))
    ));
    input.push(b"second", Boundary::End).expect("last input");

    for want in [
        input::Feed::Consumed(5),
        input::Feed::Consumed(6),
        input::Feed::Idle,
        input::Feed::Idle,
    ] {
        let (step, used) = Buf::feed(&mut input);
        assert!(matches!(step, Ok(Some(_))));
        assert!(used == want);
    }

    assert_eq!(
        events.take().as_slice(),
        [
            Event::First,
            Event::Second,
            Event::Activate,
            Event::Finished
        ]
    );
    assert!(matches!(input.work(), input::Work::Idle));

    let late = b"after-fin";
    assert!(matches!(
        input.push(late, Boundary::More),
        Err(input::PushError::Finished(owner)) if owner.as_ptr() == late.as_ptr()
    ));
}

#[test]
fn cancel_returns_queue() {
    let events = Cell::new(Vec::new());
    let mut input = input::State::open(Session(&events), Buf(VecDeque::new()));
    input.push(b"first", Boundary::More).expect("first input");
    input.push(b"second", Boundary::End).expect("queued input");
    let (step, used) = Buf::feed(&mut input);
    assert!(matches!(step, Ok(Some(_))));
    assert!(matches!(used, input::Feed::Consumed(5)));

    let mut buffer = input.into_buffer();
    assert_eq!(
        buffer.0.pop_front().expect("queued owner").as_ref(),
        b"second"
    );
    assert!(buffer.0.is_empty());
    assert_eq!(events.take().as_slice(), [Event::First]);
}

#[test]
fn empty_fin_becomes_idle() {
    let events = Cell::new(Vec::new());
    let mut input = input::State::finished(Idle(&events), Buf(VecDeque::new()));

    for after in [machine::After::Turn, machine::After::Idle] {
        assert!(matches!(input.work(), input::Work::Ready));
        let (step, used) = Buf::feed(&mut input);
        assert!(matches!(step, Ok(Some(actual)) if actual == after));
        assert!(matches!(used, input::Feed::Idle));
    }

    assert!(matches!(input.work(), input::Work::Idle));
    assert_eq!(input.finish(), Err(machine::FinishError::Finished));
    let (step, used) = Buf::feed(&mut input);
    assert!(matches!(step, Ok(None)));
    assert!(matches!(used, input::Feed::Idle));
    assert_eq!(events.take().as_slice(), [Event::Activate, Event::Finished]);
}

#[test]
fn rejects_late_input() {
    let mut input = input::State::open(Terminal, Buf(VecDeque::new()));
    let step = Buf::feed(&mut input).0;
    assert!(matches!(step, Ok(Some(machine::After::Finished))));

    let late = b"late";
    assert!(matches!(
        input.push(late, Boundary::More),
        Err(input::PushError::Finished(owner)) if owner.as_ptr() == late.as_ptr()
    ));
}

#[test]
fn pending_fin_runs_once() -> Result<(), String> {
    let events = Cell::new(Vec::new());
    let mut machine = machine::Machine::new(Ending(&events));
    assert!(matches!(
        Buf::commit(machine.prepare(Slice::new(&mut []).stage(), &mut Vec::new())),
        Ok(Some(_))
    ));
    machine.finish().expect("first input finish");

    for pending in [true, true, false] {
        let mut bytes = [];
        let mut output = Slice::new(&mut bytes);
        let Ok(Some(mut emit)) = machine.prepare(output.stage(), &mut Vec::new()) else {
            return Err("expected a staged finish".into());
        };
        assert!(matches!(emit.end(), machine::End::FinishOutput));
        if pending {
            assert!(emit.output().is_some());
            assert!(matches!(
                emit.pending::<(), ()>(()),
                machine::Transaction::Pending { .. }
            ));
            assert!(matches!(machine.hold(), machine::Hold::Held));
            assert!(matches!(machine.progress(), machine::Progress::Turn));
        } else {
            assert_eq!(
                emit.output().take().as_ref().and_then(Data::contiguous),
                Some(b"end".as_slice())
            );
            assert!(matches!(emit.commit(), machine::After::Finished));
            assert!(matches!(machine.hold(), machine::Hold::Released));
            assert!(matches!(machine.progress(), machine::Progress::Finished));
        }
    }
    assert_eq!(events.take().as_slice(), &[Event::Finished]);
    assert!(matches!(machine.input(), machine::Access::Blocked));
    assert_eq!(machine.finish(), Err(machine::FinishError::Closed));
    Ok(())
}

#[test]
fn late_fin_emits_once() -> Result<(), String> {
    let calls = Cell::new(0);
    let mut machine = machine::Machine::new(Prefix {
        calls: &calls,
        prefix: b"",
        body: false,
    });
    let mut scratch = Vec::new();
    let ControlFlow::Continue(open) = machine.egress(&mut scratch) else {
        return Err("expected open output".into());
    };
    let mut output = Slice::new(&mut []);
    let Ok(Some(mut emit)) = open.prepare(output.stage(), &mut scratch) else {
        return Err("expected output finish".into());
    };
    assert!(matches!(emit.end(), machine::End::FinishOutput));
    assert!(emit.output().is_none());
    assert!(matches!(emit.commit(), machine::After::Idle));
    machine.finish().expect("late input finish");
    assert!(matches!(
        machine.egress(&mut scratch),
        ControlFlow::Break(Ok(machine::After::Finished))
    ));
    assert_eq!(calls.get(), 1);
    Ok(())
}

#[test]
fn rejects_late_output() -> Result<(), String> {
    let calls = Cell::new(0);
    let mut machine = machine::Machine::new(Prefix {
        calls: &calls,
        prefix: b"p",
        body: false,
    });
    assert!(matches!(
        Buf::commit(machine.prepare(Slice::new(&mut []).stage(), &mut Vec::new())),
        Ok(Some(_))
    ));
    let machine::Access::Vacant(input) = machine.input() else {
        return Err("expected vacant input".into());
    };
    input.commit(
        Data::new(Shared::<resident::State<'_>>::from(b"input".as_slice()))
            .expect("nonempty input"),
    );
    let mut bytes = [0; 2];
    let mut output = Slice::new(&mut bytes);
    output.write_byte(b'q').expect("prior prefix");
    let turn = Buf::commit(machine.prepare(output.stage(), &mut Vec::new()));
    assert!(matches!(turn, Err(machine::Violation::OutputAfterFinish)));
    assert_eq!(output.into_mut(), b"q");
    assert_eq!(calls.get(), 1);
    assert!(matches!(machine.progress(), machine::Progress::Finished));
    assert!(matches!(
        Buf::commit(machine.prepare(Slice::new(&mut []).stage(), &mut Vec::new())),
        Ok(None)
    ));
    Ok(())
}

#[test]
fn rejects_pending_prefix() -> Result<(), String> {
    for body in [false, true] {
        let calls = Cell::new(0);
        let mut machine = machine::Machine::new(Prefix {
            calls: &calls,
            prefix: b"p",
            body,
        });
        let machine::Access::Vacant(input) = machine.input() else {
            return Err("expected vacant input".into());
        };
        input.commit(
            Data::new(Shared::<resident::State<'_>>::from(b"input".as_slice()))
                .expect("nonempty input"),
        );
        machine.finish().expect("input finish");
        let mut bytes = [0];
        let mut output = Slice::new(&mut bytes);
        let Ok(Some(emit)) = machine.prepare(output.stage(), &mut Vec::new()) else {
            return Err("expected output finish".into());
        };
        assert!(matches!(emit.end(), machine::End::FinishOutput));
        assert!(matches!(
            emit.pending::<(), ()>(()),
            machine::Transaction::Violation(machine::Violation::PrefixPending)
        ));
        assert!(output.is_empty());
        assert_eq!(bytes, *b"p");
        assert_eq!(calls.get(), 1);
        assert!(matches!(machine.hold(), machine::Hold::Released));
        assert!(matches!(machine.progress(), machine::Progress::Finished));
        machine.retire();
        assert!(matches!(
            Buf::commit(machine.prepare(Slice::new(&mut []).stage(), &mut Vec::new())),
            Ok(None)
        ));
    }
    Ok(())
}
