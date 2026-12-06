use o3::buffer::storage::Shared;
use std::{cell::Cell, collections::VecDeque};

use o3::buffer::{
    resident,
    write::{self, Sink as _},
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

    (input.push(b"first", Boundary::More))
        .as_ref()
        .expect("test operation must succeed");
    (input.push(b"second", Boundary::End))
        .as_ref()
        .expect("test operation must succeed");

    for want in [
        input::Feed::Consumed(5),
        input::Feed::Consumed(6),
        input::Feed::Idle,
        input::Feed::Idle,
    ] {
        let (step, used) = feed(&mut input);
        assert!(matches!(step, machine::Transaction::Committed { .. }));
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

    let fail = input
        .push(b"after-fin", Boundary::More)
        .expect_err("input after FIN must be rejected");
    match fail {
        input::PushError::Finished(owner) => assert_eq!(owner.as_ptr(), b"after-fin".as_ptr()),
        failure => assert!(
            matches!(failure, input::PushError::Finished(_)),
            "input after FIN must retain its owner"
        ),
    }
}

#[test]
fn cancellation_returns_queued_input() {
    let events = Cell::new(Vec::new());
    let mut input = input::State::open(Session(&events), Buf(VecDeque::new()));
    input.push(b"first", Boundary::More).expect("first input");
    input.push(b"second", Boundary::End).expect("queued input");
    let (step, used) = feed(&mut input);
    assert!(matches!(step, machine::Transaction::Committed { .. }));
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
fn finished_empty_input_becomes_idle() {
    let events = Cell::new(Vec::new());
    let mut input = input::State::finished(Idle(&events), Buf(VecDeque::new()));

    for after in [machine::After::Turn, machine::After::Idle] {
        assert!(matches!(input.work(), input::Work::Ready));
        let (step, used) = feed(&mut input);
        assert!(matches!(
            step,
            machine::Transaction::Committed { after: actual, .. } if actual == after
        ));
        assert!(matches!(used, input::Feed::Idle));
    }

    assert!(matches!(input.work(), input::Work::Idle));
    assert_eq!(input.finish(), Err(machine::FinishError::Finished));
    let (step, used) = feed(&mut input);
    assert!(matches!(step, machine::Transaction::Idle));
    assert!(matches!(used, input::Feed::Idle));
    assert_eq!(events.take().as_slice(), [Event::Activate, Event::Finished]);
}

#[test]
fn rejects_late_input() {
    let mut input = input::State::open(Terminal, Buf(VecDeque::new()));
    let step = feed(&mut input).0;
    assert!(matches!(
        step,
        machine::Transaction::Committed {
            after: machine::After::Finished,
            ..
        }
    ));

    let owner = b"late";
    let fail = input
        .push(owner, Boundary::More)
        .expect_err("late input must be rejected");
    match fail {
        input::PushError::Finished(fail) => assert_eq!(fail.as_ptr(), owner.as_ptr()),
        failure => assert!(
            matches!(failure, input::PushError::Finished(_)),
            "late input must retain its owner"
        ),
    }
}

#[test]
fn fin_preempts_reactivation_and_waits_for_admission() {
    let events = Cell::new(Vec::new());
    let mut machine = machine::Machine::new(Ending(&events));
    assert!(matches!(
        commit(machine.prepare(write::raw::Slice::new(&mut []).stage(), &mut Vec::new())),
        machine::Transaction::Committed { .. }
    ));
    machine.finish(()).expect("first input finish").0.commit();

    for pending in [true, true, false] {
        let mut bytes = [];
        let mut output = write::raw::Slice::new(&mut bytes);
        let turn = match machine.prepare(output.stage(), &mut Vec::new()) {
            Ok(Some(mut emit)) => {
                assert!(matches!(emit.end(), machine::End::FinishOutput));
                if emit.output().is_none() {
                    emit.reject(());
                    machine::Transaction::Rejected(())
                } else if pending {
                    emit.pending::<(), ()>(())
                } else {
                    let output = emit.output().take();
                    assert_eq!(
                        output.as_ref().and_then(|data| data.contiguous()),
                        Some(b"end".as_slice())
                    );
                    drop(output);
                    machine::Transaction::Committed {
                        receipt: (),
                        after: emit.commit(),
                    }
                }
            }
            Ok(None) => machine::Transaction::Idle,
            Err(error) => machine::Transaction::Violation(error),
        };
        if pending {
            assert!(matches!(turn, machine::Transaction::Pending { .. }));
            assert!(matches!(machine.hold(), machine::Hold::Held));
            assert!(matches!(machine.progress(), machine::Progress::Turn));
        } else {
            assert!(matches!(
                turn,
                machine::Transaction::Committed {
                    after: machine::After::Finished,
                    ..
                }
            ));
            assert!(matches!(machine.hold(), machine::Hold::Released));
            assert!(matches!(machine.progress(), machine::Progress::Finished));
        }
    }
    assert_eq!(events.take().as_slice(), &[Event::Finished]);
    assert!(matches!(machine.input(), machine::Access::Blocked));
    assert!(matches!(
        machine.finish(()),
        Err((machine::FinishError::Closed, ()))
    ));
}

#[test]
fn late_input_finish_does_not_repeat_output_fin() {
    let calls = Cell::new(0);
    let mut machine = machine::Machine::new(Prefix {
        calls: &calls,
        written: 0,
        body: false,
    });
    for (finish, end, after) in [
        (false, machine::End::FinishOutput, machine::After::Idle),
        (true, machine::End::Open, machine::After::Finished),
    ] {
        if finish {
            machine.finish(()).expect("late input finish").0.commit();
        }
        let turn = match machine.prepare_output(&mut Vec::new()) {
            std::ops::ControlFlow::Break(result) => {
                assert!(finish);
                match result {
                    Ok(after) => machine::Transaction::Committed { receipt: (), after },
                    Err(error) => machine::Transaction::Violation(error),
                }
            }
            std::ops::ControlFlow::Continue(machine) => {
                let mut bytes = [];
                let mut output = write::raw::Slice::new(&mut bytes);
                match machine.prepare(output.stage(), &mut Vec::new()) {
                    Ok(Some(mut emit)) => {
                        assert!(emit.end() == end);
                        if emit.output().is_none() {
                            machine::Transaction::Committed {
                                receipt: (),
                                after: emit.commit(),
                            }
                        } else {
                            emit.reject(());
                            machine::Transaction::Rejected(())
                        }
                    }
                    Ok(None) => machine::Transaction::Idle,
                    Err(error) => machine::Transaction::Violation(error),
                }
            }
        };
        assert!(matches!(
            turn,
            machine::Transaction::Committed { after: actual, .. } if actual == after
        ));
    }
    assert_eq!(calls.get(), 1);
}

#[test]
fn rejects_output_after_finish_before_admission() {
    let calls = Cell::new(0);
    let mut machine = machine::Machine::new(Prefix {
        calls: &calls,
        written: 1,
        body: false,
    });
    assert!(matches!(
        commit(machine.prepare(write::raw::Slice::new(&mut []).stage(), &mut Vec::new())),
        machine::Transaction::Committed { .. }
    ));
    let machine::Access::Vacant(input) = machine.input() else {
        panic!("vacant input");
    };
    input.commit(
        o3::buffer::segments::raw::Data::new(Shared::<resident::State<'_>>::from(
            b"input".as_slice(),
        ))
        .expect("nonempty input"),
    );
    let mut bytes = [0; 2];
    let mut output = write::raw::Slice::new(&mut bytes);
    output.write_byte(b'q').expect("prior prefix");
    let turn = commit(machine.prepare(output.stage(), &mut Vec::new()));
    assert!(matches!(
        turn,
        machine::Transaction::Violation(machine::Violation::OutputAfterFinish)
    ));
    assert_eq!(output.into_mut(), b"q");
    assert_eq!(calls.get(), 1);
    assert!(matches!(machine.progress(), machine::Progress::Finished));
    assert!(matches!(
        commit(machine.prepare(write::raw::Slice::new(&mut []).stage(), &mut Vec::new())),
        machine::Transaction::Idle
    ));
}

#[test]
fn prefix_cannot_be_pending_or_blocked() {
    for body in [false, true] {
        let calls = Cell::new(0);
        let mut machine = machine::Machine::new(Prefix {
            calls: &calls,
            written: 1,
            body,
        });
        let machine::Access::Vacant(input) = machine.input() else {
            panic!("vacant input");
        };
        input.commit(
            o3::buffer::segments::raw::Data::new(Shared::<resident::State<'_>>::from(
                b"input".as_slice(),
            ))
            .expect("nonempty input"),
        );
        machine.finish(()).expect("input finish").0.commit();
        let mut bytes = [0];
        let mut output = write::raw::Slice::new(&mut bytes);
        let turn = match machine.prepare(output.stage(), &mut Vec::new()) {
            Ok(Some(emit)) => {
                assert!(matches!(emit.end(), machine::End::FinishOutput));
                emit.pending::<(), ()>(())
            }
            Ok(None) => machine::Transaction::Idle,
            Err(error) => machine::Transaction::Violation(error),
        };
        assert!(matches!(
            turn,
            machine::Transaction::Violation(machine::Violation::PrefixPending)
        ));
        assert!(output.is_empty());
        assert_eq!(bytes, *b"p");
        assert_eq!(calls.get(), 1);
        assert!(matches!(machine.hold(), machine::Hold::Released));
        assert!(matches!(machine.progress(), machine::Progress::Finished));
        machine.retire();
        assert!(matches!(
            commit(machine.prepare(write::raw::Slice::new(&mut []).stage(), &mut Vec::new())),
            machine::Transaction::Idle
        ));
    }
}
