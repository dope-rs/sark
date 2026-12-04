use crate::{
    ServerRole,
    conn::{event, machine, machine::streams},
    frame::numbers,
    server::{
        app, response,
        task::{input::reject, timers::Transitions},
    },
    stream,
};
use o3::{
    buffer::{hold, resident, storage::Shared, write},
    depot::{array::Index, queue::indexed::lanes::entry},
};
use sark_core::{
    deadline::timeline::Transition,
    duplex::{self, input, machine::FinishError},
    life::{self, exchange, owners},
    manifold::{
        schedule::{ControlTurn, DataTurn, WorkClass},
        stream::Boundary,
    },
};
use sark_http::field::metadata::section::rules;
use std::{ops::ControlFlow, ptr};

#[repr(C)]
pub struct DuplexState<Tag, I> {
    pub tag: Tag,
    pub input: I,
}

impl<'d, Tag: Copy, D: duplex::Session<'d>> DuplexState<Tag, input::State<'d, D, event::Buf<'d>>> {
    /// # Safety
    /// This is the selected live Duplex output and its original held stream.
    pub unsafe fn receive<'row, I, C: Copy, F, M, const DATA: usize, const HEAD: bool>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: C,
        mode: &mut M,
    ) where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        use duplex::input::PushError;
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = exchange::Id::new(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let applied = 'applied: {
            let duplex = &mut unsafe {
                &mut *row
                    .as_mut_ptr()
                    .cast::<DuplexState<Tag, input::State<'d, D, event::Buf<'d>>>>()
                    .as_ptr()
            }
            .input;
            for data in data {
                if let Err(error) = duplex.push(data, boundary) {
                    let code = match error {
                        PushError::Buffer(rejected) => {
                            let (data, error) = rejected.into_parts();
                            data.discard();
                            error.code()
                        }
                        PushError::Finished(data) => {
                            data.discard();
                            numbers::ErrorCode::ProtocolError
                        }
                        PushError::Finish { input: data, error } => {
                            data.discard();
                            finish(error)
                        }
                    };
                    break 'applied Err(code);
                }
            }
            if DATA == 0 {
                if let Err(error) = duplex.finish() {
                    break 'applied Err(finish(error));
                }
            }
            Ok(())
        };
        match applied {
            Ok(()) => {
                if !HEAD {
                    let lane = Index::<9>::at::<1>();
                    if row.lane() != Some(lane) {
                        row.move_to_back(lane);
                    }
                }
            }
            Err(code) => {
                let mut vacant = row.into_uninit();
                response::raw::retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
                if HEAD {
                    let _ = carrier.streams().headers().discard(key);
                }
                unsafe {
                    vacant
                        .as_mut_ptr()
                        .cast::<DuplexState<Tag, input::State<'d, D, event::Buf<'d>>>>()
                        .as_ptr()
                        .drop_in_place();
                    carrier.streams().unhold(key);
                }
                drop(vacant);
                call.retire(mode, life::Outcome::Rejected);
            }
        }
    }

    /// # Safety
    /// This exact selected Duplex owns the connection's established duplex hold.
    pub unsafe fn send<'row, I, F, Owner: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<Owner, stream::Key>>,
    {
        use sark_core::{
            duplex::{
                input::{Feed, Work},
                machine,
            },
            manifold::schedule::{ControlTurn, DataTurn, WorkClass},
        };
        let key = row.key();
        let pointer = row
            .as_mut_ptr()
            .cast::<DuplexState<Tag, input::State<'d, D, event::Buf<'d>>>>();
        let step = {
            let duplex = unsafe { &mut (*pointer.as_ptr()).input };
            let mut bytes = [];
            let mut output = write::raw::Slice::new(&mut bytes);
            let (prepared, feed) = duplex.prepare(output.stage(), &mut Vec::new());
            let step = match prepared {
                Ok(None) => machine::Transaction::Idle,
                Err(error) => machine::Transaction::Violation(error),
                Ok(Some(mut emission)) => {
                    let end = emission.end();
                    let output = emission.output();
                    let parent = ptr::NonNull::from(&mut *output);
                    match output {
                        Some(data) => {
                            let data = ptr::NonNull::from(data);
                            let boundary = match end {
                                machine::End::Open => Boundary::More,
                                machine::End::FinishOutput | machine::End::FinishSession => {
                                    Boundary::End
                                }
                            };
                            let result = {
                                match streams::Writer::new(carrier, key) {
                                    Ok(mut writer) => unsafe {
                                        writer.send_data(
                                            data,
                                            parent,
                                            boundary,
                                            &mut owners::Sink::new(mode, owner),
                                        )
                                    },
                                    Err(error) => Err(error),
                                }
                            };
                            match result {
                                Ok(ControlFlow::Break(block)) => {
                                    emission.pending(ControlFlow::Break(block))
                                }
                                Ok(ControlFlow::Continue(_)) => {
                                    if emission.output().is_none() {
                                        machine::Transaction::Committed {
                                            receipt: ControlFlow::Continue(()),
                                            after: emission.commit(),
                                        }
                                    } else {
                                        emission.pending(ControlFlow::Continue(()))
                                    }
                                }
                                Err(error) => {
                                    let code =
                                        response::raw::reported(owner, key, error, mode, report);
                                    machine::Transaction::Rejected(emission.reject(code))
                                }
                            }
                        }
                        None => match end {
                            machine::End::Open => machine::Transaction::Committed {
                                receipt: ControlFlow::Continue(()),
                                after: emission.commit(),
                            },
                            machine::End::FinishOutput | machine::End::FinishSession => {
                                let result = {
                                    match streams::Writer::new(carrier, key) {
                                        Ok(mut writer) => writer.send_parts(
                                            &[],
                                            &[],
                                            Boundary::End,
                                            streams::Limit::QUANTUM,
                                        ),
                                        Err(error) => Err(error),
                                    }
                                };
                                match result {
                                    Ok(ControlFlow::Continue(_)) => {
                                        machine::Transaction::Committed {
                                            receipt: ControlFlow::Continue(()),
                                            after: emission.commit(),
                                        }
                                    }
                                    Ok(ControlFlow::Break(block)) => {
                                        emission.pending(ControlFlow::Break(block))
                                    }
                                    Err(error) => {
                                        let code = response::raw::reported(
                                            owner, key, error, mode, report,
                                        );
                                        machine::Transaction::Rejected(emission.reject(code))
                                    }
                                }
                            }
                        },
                    }
                }
            };
            match feed {
                Feed::Idle | Feed::Consumed(()) => {}
            }
            step
        };
        let code = match step {
            machine::Transaction::Idle => {
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data).apply(row);
            }
            machine::Transaction::Pending {
                receipt: ControlFlow::Break(block),
            } => {
                return ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data)
                    .apply(row);
            }
            machine::Transaction::Pending {
                receipt: ControlFlow::Continue(()),
            }
            | machine::Transaction::Committed {
                after: machine::After::Turn,
                ..
            } => {
                return ControlTurn::from_step(
                    DataTurn::Progress(WorkClass::Data),
                    WorkClass::Data,
                )
                .apply(row);
            }
            machine::Transaction::Committed {
                after: machine::After::Idle,
                ..
            } => {
                let step = match unsafe { &(*pointer.as_ptr()).input }.work() {
                    Work::Idle => DataTurn::Idle,
                    Work::Ready => DataTurn::Progress(WorkClass::Data),
                };
                return ControlTurn::from_step(step, WorkClass::Data).apply(row);
            }
            machine::Transaction::Committed {
                after: machine::After::Finished,
                ..
            } => {
                unsafe { pointer.as_ptr().drop_in_place() };
                drop(row.into_uninit());
                unsafe { carrier.streams().unhold(key) };
                exchange::Id::new(owner, key).retire(mode, life::Outcome::Completed);
                return ControlTurn::from_step(DataTurn::Complete, WorkClass::Data);
            }
            machine::Transaction::Rejected(code) => code,
            machine::Transaction::Violation(
                machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending,
            ) => numbers::ErrorCode::InternalError,
        };
        unsafe { pointer.as_ptr().drop_in_place() };
        drop(row.into_uninit());
        unsafe { carrier.streams().unhold(key) };

        reject::raw::close::<_, _, _, _, true>(carrier, exchange::Id::new(owner, key), code, mode);
        ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
    }

    /// # Safety
    /// The selected DuplexHead owns the still-live hold and pending HPACK transaction.
    pub unsafe fn head<'row, I, F, Owner: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        duo_tag: Tag,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<Owner, stream::Key>>,
    {
        let key = row.key();
        let pointer = row
            .as_mut_ptr()
            .cast::<DuplexState<Tag, input::State<'d, D, event::Buf<'d>>>>();
        let call = exchange::Id::new(owner, key);
        match carrier.streams().headers().try_commit(key) {
            Ok(ControlFlow::Break(_)) => {
                ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row)
            }
            Ok(ControlFlow::Continue(())) => {
                if M::ENABLED || <M::Observer as Transitions>::ENABLED {
                    mode.observe(life::Event::ResponseCommitted {
                        exchange: call,
                        body_bytes: 0,
                        charge: hold::Charge::default(),
                        linked: hold::Charge::default(),
                    });
                }
                unsafe { (*pointer.as_ptr()).tag = duo_tag };
                ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                    .apply(row)
            }
            Err(error) => {
                unsafe { pointer.as_ptr().drop_in_place() };
                drop(row.into_uninit());
                unsafe { carrier.streams().unhold(key) };
                let code = response::raw::reported(owner, key, error, mode, report);

                reject::raw::close::<_, _, _, _, true>(carrier, call, code, mode);
                ControlTurn::idle()
            }
        }
    }
}

const fn finish(error: FinishError) -> numbers::ErrorCode {
    match error {
        FinishError::Finished | FinishError::Closed => numbers::ErrorCode::ProtocolError,
    }
}

const _: () = {
    assert!(
        size_of::<input::State<'static, duplex::Never, event::Buf<'static>>>()
            <= size_of::<event::Buf<'static>>()
                + size_of::<duplex::machine::Machine<'static, duplex::Never>>()
                + 8
    );
};
