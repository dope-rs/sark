use o3::buffer::storage::Shared;
use dope::core::driver::schedule::clock;
use o3::{
    buffer::{
        resident,
        segments,
        storage::NonEmpty,
    },
    depot::capacity::Count,
    mem::raw::Owner,
};
use sark_core::{deadline, manifold::schedule};
use sark_h2::{conn, server::app::Capacity, stream::Key};

use crate::server::{
    config::Limits,
    input,
    runtime::state::{Error, lanes},
};

pub struct Store<'d, R, P: Iterator, T = ()> {
    pub(in crate::server) rows: schedule::Runtime<
        Key,
        crate::server::call::State<'d, R, P, crate::Code, T>,
        conn::DataBlock,
    >,
    pub(in crate::server) io: Io<'d>,
}

pub struct Io<'d> {
    pub(in crate::server) input: input::Store<'d>,
    pub(in crate::server) segments: Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    pub(in crate::server) output_messages: usize,
    pub(in crate::server) output_bytes: usize,
    pub(in crate::server) work: lanes::Schedule,
    pub(in crate::server) egress_released: bool,
    pub(in crate::server) deadline_capacity: Count,
    pub(in crate::server) call_deadlines: Option<deadline::Exact<Key, clock::Deadline<'d>>>,
}

impl<'d, R, P: Iterator, T> Store<'d, R, P, T> {
    pub(in crate::server) fn try_new(limits: &Limits, cap: Capacity) -> Result<Self, Error> {
        let input = limits.input();
        Ok(Self {
            rows: schedule::Runtime::try_bounded(cap.streams(), cap.streams())
                .map_err(Error::Storage)?,
            io: Io {
                input: input::Store::try_new(cap.streams(), Count::new(cap.data()), input.count())
                    .map_err(Error::Storage)?,
                segments: segments::raw::Header::try_new(segments::Plan {
                    segments: input.segments(),
                    chains: input.segments() / 2,
                })
                .map_err(Error::Storage)?,
                output_messages: 0,
                output_bytes: 0,
                work: lanes::Schedule::default(),
                egress_released: false,
                deadline_capacity: cap.streams(),
                call_deadlines: None,
            },
        })
    }
}

impl Io<'_> {
    pub fn cancel_deadline(&mut self, key: Key) {
        if let Some(book) = &mut self.call_deadlines {
            use deadline::Book as _;
            book.cancel(key);
        }
    }
}
