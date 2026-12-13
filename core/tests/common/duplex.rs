use std::{borrow::BorrowMut, cell::Cell, collections::VecDeque, convert::Infallible};

use dope_test::harness::observe::VecCellExt as _;
use o3::{
    buffer::{
        resident, segments, storage,
        write::{self, Sink as _, consume},
    },
    mem::Rejected,
};
use sark_core::duplex::{self, Directive, input, machine};

#[derive(Default)]
pub struct Buf(pub VecDeque<storage::NonEmpty<storage::Shared>>);

impl Buf {
    pub fn try_queue(machine: &mut machine::Machine<'_, Session<'_>>) -> Result<(), String> {
        let machine::Access::Vacant(input) = machine.input() else {
            return Err("expected vacant input".into());
        };
        let owner = storage::Shared::<resident::State<'_>>::from(b"input".as_slice());
        let Some(data) = Data::new(owner) else {
            unreachable!("input")
        };
        input.commit(data);
        Ok(())
    }

    pub fn commit<'turn, 'out, 'd, D: duplex::Session<'d>, L: BorrowMut<usize>>(
        prepared: Result<Option<machine::Emission<'turn, 'out, 'd, D, L>>, machine::Violation>,
    ) -> Result<Option<machine::After>, machine::Violation> {
        Ok(prepared?.map(|mut emission| {
            assert!(emission.output().is_none());
            emission.commit()
        }))
    }

    pub fn feed<'d, D: duplex::Session<'d>>(
        input: &mut input::State<'d, D, Self>,
    ) -> (
        Result<Option<machine::After>, machine::Violation>,
        input::Feed<usize>,
    ) {
        let mut output = write::raw::Slice::new(&mut []);
        let (prepared, feed) = input.prepare(output.stage(), &mut Vec::new());
        (Self::commit(prepared), feed)
    }
}

impl<'d> input::Buf<'d> for Buf {
    type Input = &'d [u8];
    type Error = storage::AllocError;
    type Receipt = usize;

    fn state(&self) -> input::Buffer {
        if self.0.is_empty() {
            input::Buffer::Empty
        } else {
            input::Buffer::Queued
        }
    }

    fn push(&mut self, input: Self::Input) -> Result<(), Rejected<Self::Input, Self::Error>> {
        if let Err(error) = consume::Error::check(input.len(), 6) {
            return Err(Rejected::new(input, storage::AllocError::Capacity(error)));
        }
        let source = match storage::NonEmpty::try_new(input) {
            Ok(source) => source,
            Err(_) => return Ok(()),
        };
        let owned = match storage::NonEmpty::<storage::Shared>::try_from(source) {
            Ok(owned) => owned,
            Err(error) => return Err(Rejected::new(input, error)),
        };
        self.0.push_back(owned);
        Ok(())
    }

    fn take(&mut self) -> input::Take<'d, Self::Receipt> {
        let Some(input) = self.0.pop_front() else {
            return input::Take::Empty;
        };
        let receipt = input.len().get();
        input::Take::Item {
            input: storage::NonEmpty::<storage::Shared<resident::State<'d>>>::from(input).into(),
            receipt,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    First,
    Second,
    Bad,
    Activate,
    Finished,
}

type Data<'d> = segments::raw::Data<'d, (), Infallible>;

pub enum Session<'a> {
    Ordered(&'a Cell<Vec<Event>>),
    Idle(&'a Cell<Vec<Event>>),
    Terminal,
    Ending(&'a Cell<Vec<Event>>),
    Prefix {
        calls: &'a Cell<usize>,
        prefix: &'a [u8],
        body: bool,
    },
}

impl<'d> duplex::Session<'d> for Session<'_> {
    fn receive(
        &mut self,
        input: Data<'d>,
        output: write::raw::Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
        pending: &mut Option<Data<'d>>,
    ) -> Directive {
        match *self {
            Self::Ordered(events) => events.push(match input.contiguous() {
                Some(b"first") => Event::First,
                Some(b"second") => Event::Second,
                _ => Event::Bad,
            }),
            Self::Idle(events) => events.push(Event::Bad),
            Self::Terminal => unreachable!("receive"),
            Self::Ending(_) => {}
            Self::Prefix { .. } => return self.finish(output, scratch, pending),
        }
        Directive::Wait
    }

    fn finish(
        &mut self,
        mut output: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        pending: &mut Option<Data<'d>>,
    ) -> Directive {
        match *self {
            Self::Ordered(events) => {
                events.push(Event::Finished);
                return Directive::FinishSession;
            }
            Self::Idle(events) => {
                events.push(Event::Finished);
                return Directive::Wait;
            }
            Self::Terminal => unreachable!("finish"),
            Self::Ending(events) => events.push(Event::Finished),
            Self::Prefix {
                calls,
                prefix,
                body,
            } => {
                calls.set(calls.get() + 1);
                assert_eq!(output.write_slice(prefix), Ok(()));
                if !body {
                    return Directive::FinishOutput;
                }
            }
        }
        *pending = Data::new(storage::Shared::<resident::State<'_>>::from(
            b"end".as_slice(),
        ));
        Directive::FinishOutput
    }

    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<Data<'d>>,
    ) -> Directive {
        match *self {
            Self::Ordered(events) => {
                events.push(Event::Activate);
                Directive::Activate
            }
            Self::Idle(events) => {
                events.push(Event::Activate);
                Directive::Wait
            }
            Self::Terminal => Directive::FinishSession,
            Self::Ending(_) => Directive::Activate,
            Self::Prefix { .. } => Directive::FinishOutput,
        }
    }
}
