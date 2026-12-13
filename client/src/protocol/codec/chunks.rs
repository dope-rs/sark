use o3::buffer::storage::Shared;
use std::ops::ControlFlow;

use dope::core::io::transfer;
use o3::buffer::{self, hold, resident, storage::Owned};
use sark_http::h1::{chunk::trailer, codec::decode::chunks};

use crate::protocol::{
    Error,
    codec::{
        Consumed, output, pending, sealed,
        state::{Framing, State},
    },
    response,
};

pub(crate) enum Next<'a, 'd, R> {
    Wait,
    More(Consumed<'a, R>),
    Data(Consumed<'a, R>, [Option<response::Data<'d>>; 2]),
    Done(
        Consumed<'a, R>,
        Option<response::Data<'d>>,
        Option<response::Fields<'d>>,
    ),
}

pub(crate) struct Chunks<'d> {
    decoder: Decoding<'d>,
    pending: pending::Pending<'d>,
}

enum Decoding<'d> {
    Body(chunks::Decoder),
    Trailers(trailer::State<'d>),
}

impl<'d> Chunks<'d> {
    pub(super) fn new(max_body: usize) -> Self {
        Self {
            decoder: Decoding::Body(chunks::Decoder::with_limit(max_body)),
            pending: pending::Pending::new(),
        }
    }

    fn append<'input, P>(
        budget: resident::Budget<'d>,
        mut plan: trailer::Plan<'input, 'd, P>,
    ) -> Result<trailer::Append<'input, 'd, P>, (trailer::State<'d>, Error)> {
        loop {
            let rejected = match plan.try_append() {
                Ok(append) => return Ok(append),
                Err(rejected) => rejected,
            };
            let (retained, error) = rejected.into_parts();
            plan = retained;
            let (required, _) = error.into_parts();
            let owner = match Self::allocate(budget, plan.prefix_len() + required.get(), usize::MAX)
            {
                Ok(owner) => owner,
                Err(error) => return Err((plan.cancel(), error)),
            };
            if let Err(rejected) = plan.try_grow(owner) {
                return Err((plan.cancel(), Error::TrailerStore(rejected.discard())));
            }
        }
    }

    fn allocate(
        budget: resident::Budget<'d>,
        required: usize,
        maximum: usize,
    ) -> Result<Owned<resident::Budget<'d>>, Error> {
        let resident = required
            .saturating_sub(2)
            .saturating_mul(sealed::MAX_RESIDENT_AMPLIFICATION)
            .max(required);
        let capacity = required
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX)
            .min(maximum)
            .min(resident)
            .min(buffer::raw::Policy::available(budget).max(required));
        Owned::try_allocate(budget, capacity)
            .map_err(|error| Error::Retention(hold::Error::Resident(error.into())))
    }

    fn retain<R: hold::raw::Retain<'d>>(
        source: buffer::View<'_, R>,
        bytes: &[u8],
        budget: &resident::Budget<'d, R::Payer>,
    ) -> Result<Option<Shared<resident::State<'d>>>, Error> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let start = bytes.as_ptr().addr() - source.as_slice().as_ptr().addr();
        let view = source
            .try_get(start..start + bytes.len())
            .map_err(Error::Range)?;
        sealed::retain(view, budget).map(Some)
    }

    pub(crate) fn read<'a, R>(
        self,
        state: &mut State<'d>,
        source: &'a mut R,
        budget: &resident::Budget<'d, R::Payer>,
    ) -> Result<Next<'a, 'd, R>, Error>
    where
        R: hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let Chunks {
            decoder,
            mut pending,
        } = self;
        match decoder {
            Decoding::Body(mut decoder) => {
                let mark = decoder;
                let error = 'body: {
                    let input = buffer::View::new(&*source);
                    let plan = match decoder.decode_max(input.as_slice(), output::DATA_LIMIT) {
                        Ok(plan) => plan,
                        Err(error) => break 'body Error::Chunk(error),
                    };
                    let event = match plan.into_trailer() {
                        Ok(trailer) => {
                            let count = trailer.consumed();
                            let owner = match Chunks::allocate(
                                budget.any(),
                                trailer.prefix_len(),
                                trailer::Pending::CAPACITY,
                            ) {
                                Ok(owner) => owner,
                                Err(error) => break 'body error,
                            };
                            let trailers = match trailer.try_store(owner) {
                                Ok(trailers) => trailers,
                                Err(rejected) => {
                                    break 'body Error::TrailerStore(rejected.discard());
                                }
                            };
                            let consumed =
                                match buffer::raw::Input::from(source).try_prefix(0, count) {
                                    Ok(consumed) => consumed,
                                    Err(error) => break 'body Error::Input(error),
                                };
                            state.framing = Framing::Chunked(Chunks {
                                decoder: Decoding::Trailers(trailers),
                                pending,
                            });
                            return Ok(Next::More(consumed));
                        }
                        Err(plan) => plan.commit(&mut decoder),
                    };
                    match event {
                        chunks::Event::NeedMore(count) => {
                            state.framing = Framing::Chunked(Chunks {
                                decoder: Decoding::Body(decoder),
                                pending,
                            });
                            let Some(count) = count else {
                                return Ok(Next::Wait);
                            };
                            let consumed = buffer::raw::Input::from(source)
                                .try_prefix(0, count)
                                .map_err(Error::Input)?;
                            return Ok(Next::More(consumed));
                        }
                        chunks::Event::Chunk {
                            consumed: count,
                            bytes,
                            ..
                        } => {
                            let copy_len =
                                if pending.is_empty() && bytes.len() == output::DATA_LIMIT {
                                    0
                                } else {
                                    bytes.len().min(pending.remaining())
                                };
                            let (copied, tail) = bytes.split_at(copy_len);
                            let retained = match Self::retain(input, tail, budget) {
                                Ok(owner) => owner,
                                Err(error) => break 'body error,
                            };
                            if !copied.is_empty()
                                && let Err(error) = pending.extend(budget.any(), copied)
                            {
                                break 'body error;
                            }
                            let consumed =
                                match buffer::raw::Input::from(source).try_prefix(0, count) {
                                    Ok(consumed) => consumed,
                                    Err(error) => break 'body Error::Input(error),
                                };
                            let first = pending.take_full();
                            state.framing = Framing::Chunked(Chunks {
                                decoder: Decoding::Body(decoder),
                                pending,
                            });
                            return Ok(Next::Data(
                                consumed,
                                [first, retained].map(|data| data.map(response::Data::from_owner)),
                            ));
                        }
                        chunks::Event::Done {
                            consumed: count,
                            fields,
                        } => {
                            let fields = match Self::retain(input, fields.section(), budget) {
                                Ok(owner) => owner.map(response::Fields::admit),
                                Err(error) => break 'body error,
                            };
                            let consumed =
                                match buffer::raw::Input::from(source).try_prefix(0, count) {
                                    Ok(consumed) => consumed,
                                    Err(error) => break 'body Error::Input(error),
                                };
                            let data = pending.finish()?;
                            state.framing = Framing::Head;
                            return Ok(Next::Done(
                                consumed,
                                data.map(response::Data::from_owner),
                                fields,
                            ));
                        }
                    }
                };
                state.framing = Framing::Chunked(Chunks {
                    decoder: Decoding::Body(mark),
                    pending,
                });
                Err(error)
            }
            Decoding::Trailers(trailers) => 'trailers: {
                let (trailers, error) = 'failure: {
                    let plan = match trailers.prepare(source.as_ref()) {
                        Ok(plan) => plan,
                        Err(rejected) => {
                            let (trailers, error) = rejected.into_parts();
                            break 'failure (trailers, Error::Trailer(error));
                        }
                    };
                    match plan {
                        ControlFlow::Continue((plan, count)) => {
                            let append = match Self::append(budget.any(), plan) {
                                Ok(append) => append,
                                Err(error) => break 'failure error,
                            };
                            state.framing = Framing::Chunked(Chunks {
                                decoder: Decoding::Trailers(append.commit()),
                                pending,
                            });
                            let Some(count) = count else {
                                return Ok(Next::Wait);
                            };
                            break 'trailers buffer::raw::Input::from(source)
                                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                                .map(Next::More)
                                .map_err(Error::Input);
                        }
                        ControlFlow::Break((plan, count)) => {
                            let append = match Self::append(budget.any(), plan) {
                                Ok(append) => append,
                                Err(error) => break 'failure error,
                            };
                            let data = match pending.finish() {
                                Ok(data) => data,
                                Err(error) => break 'failure (append.cancel().cancel(), error),
                            };
                            let owner = append.commit();
                            let consumed = buffer::raw::Input::from(source)
                                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                                .map_err(Error::Input)?;
                            let fields = (!owner.is_empty())
                                .then(|| response::Fields::admit(Shared::from(owner)));
                            state.framing = Framing::Head;
                            return Ok(Next::Done(
                                consumed,
                                data.map(response::Data::from_owner),
                                fields,
                            ));
                        }
                    }
                };
                state.framing = Framing::Chunked(Chunks {
                    decoder: Decoding::Trailers(trailers),
                    pending,
                });
                Err(error)
            }
        }
    }
}
