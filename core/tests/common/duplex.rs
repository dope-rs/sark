use o3::buffer::write;
use std::{cell::Cell, collections::VecDeque, convert::Infallible};

use dope_test::harness::observe::VecCellExt as _;
use o3::buffer::segments;
use o3::{
    buffer::{resident, storage, write::Sink as _},
    mem::Rejected,
};
use sark_core::duplex::{self, input, machine};

pub struct Buf(pub VecDeque<storage::NonEmpty<storage::Shared>>);

pub fn commit<'turn, 'out, 'd, D, L>(
    prepared: Result<Option<machine::Emission<'turn, 'out, 'd, D, L>>, machine::Violation>,
) -> machine::Transaction<(), ()>
where
    D: duplex::Session<'d>,
    L: std::borrow::BorrowMut<usize>,
{
    match prepared {
        Ok(None) => machine::Transaction::Idle,
        Err(error) => machine::Transaction::Violation(error),
        Ok(Some(mut emission)) => {
            if emission.output().is_none() {
                machine::Transaction::Committed {
                    receipt: (),
                    after: emission.commit(),
                }
            } else {
                machine::Transaction::Rejected(emission.reject(()))
            }
        }
    }
}

pub fn feed<'d, D: duplex::Session<'d>>(
    input: &mut input::State<'d, D, Buf>,
) -> (machine::Transaction<(), ()>, input::Feed<usize>) {
    let mut bytes = [];
    let mut output = write::raw::Slice::new(&mut bytes);
    let (prepared, feed) = input.prepare(output.stage(), &mut Vec::new());
    (commit(prepared), feed)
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
        let source = match storage::NonEmpty::try_new(input) {
            Ok(source) => source,
            Err(_) => return Ok(()),
        };
        let owned = storage::NonEmpty::<storage::Shared>::try_from(source)
            .map_err(|error| Rejected::new(input, error))?;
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

pub struct Session<'a>(pub &'a Cell<Vec<Event>>);
pub struct Idle<'a>(pub &'a Cell<Vec<Event>>);
pub struct Terminal;

pub struct Ending<'a>(pub &'a Cell<Vec<Event>>);

impl<'d> duplex::Session<'d> for Ending<'_> {
    fn receive(
        &mut self,
        _: segments::raw::Data<'d, (), Infallible>,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        duplex::Directive::Wait
    }

    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        duplex::Directive::Activate
    }

    fn finish(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        self.0.push(Event::Finished);
        *pending = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            b"end".as_slice(),
        ));
        duplex::Directive::FinishOutput
    }
}

impl<'d> duplex::Session<'d> for Session<'_> {
    fn receive(
        &mut self,
        input: segments::raw::Data<'d, (), Infallible>,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        let event = match input.contiguous() {
            Some(b"first") => Event::First,
            Some(b"second") => Event::Second,
            _ => Event::Bad,
        };
        self.0.push(event);
        duplex::Directive::Wait
    }
    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        self.0.push(Event::Activate);
        duplex::Directive::Activate
    }
    fn finish(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        self.0.push(Event::Finished);
        duplex::Directive::FinishSession
    }
}

impl<'d> duplex::Session<'d> for Terminal {
    fn receive(
        &mut self,
        _: segments::raw::Data<'d, (), Infallible>,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        duplex::Directive::FinishSession
    }
    fn finish(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        duplex::Directive::FinishOutput
    }
    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        duplex::Directive::FinishSession
    }
}

impl<'d> duplex::Session<'d> for Idle<'_> {
    fn receive(
        &mut self,
        _: segments::raw::Data<'d, (), Infallible>,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        self.0.push(Event::Bad);
        duplex::Directive::Wait
    }

    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        self.0.push(Event::Activate);
        duplex::Directive::Wait
    }

    fn finish(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        self.0.push(Event::Finished);
        duplex::Directive::Wait
    }
}

pub struct Prefix<'a> {
    pub calls: &'a Cell<usize>,
    pub written: usize,
    pub body: bool,
}

impl<'d> duplex::Session<'d> for Prefix<'_> {
    fn receive(
        &mut self,
        _: segments::raw::Data<'d, (), Infallible>,
        output: write::raw::Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        self.finish(output, scratch, pending)
    }

    fn finish(
        &mut self,
        mut output: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        self.calls.set(self.calls.get() + 1);
        output
            .write_slice(&b"p"[..self.written])
            .expect("prefix capacity");
        if self.body {
            *pending = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
                b"end".as_slice(),
            ));
        }
        duplex::Directive::FinishOutput
    }

    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> duplex::Directive {
        duplex::Directive::FinishOutput
    }
}
