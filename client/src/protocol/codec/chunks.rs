use o3::buffer::storage::Shared;
use std::ops::ControlFlow;

use dope::core::io::transfer;
use o3::buffer::{self, hold, resident, storage::Owned, write::consume};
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

    fn grow<T>(
        budget: resident::Budget<'d>,
        plan: &mut trailer::Plan<'_, 'd, T>,
        error: consume::Error,
    ) -> Result<(), Error> {
        let (required, _) = error.into_parts();
        let owner = Self::allocate(budget, plan.len() + required.get(), usize::MAX)?;
        plan.try_grow(owner)
            .map_err(|rejected| Error::TrailerStore(rejected.discard()))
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
        Owned::try_allocate(&budget, capacity)
            .map_err(|error| Error::Retention(hold::Error::Resident(error.into())))
    }

    fn retain<R: hold::raw::Retain<'d>>(
        source: buffer::View<'_, R>,
        bytes: &[u8],
        budget: &resident::Budget<'d>,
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
        budget: &resident::Budget<'d>,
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
                                state.budget,
                                trailer.len(),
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
                                && let Err(error) = pending.extend(state.budget, copied)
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
            Decoding::Trailers(trailers) => {
                let plan = match trailers.prepare(source.as_ref()) {
                    Ok(plan) => plan,
                    Err(rejected) => {
                        let (trailers, error) = rejected.into_parts();
                        state.framing = Framing::Chunked(Chunks {
                            decoder: Decoding::Trailers(trailers),
                            pending,
                        });
                        return Err(Error::Trailer(error));
                    }
                };
                match plan {
                    ControlFlow::Continue((mut plan, count)) => loop {
                        match plan.try_append() {
                            Ok(()) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Trailers(plan.cancel()),
                                    pending,
                                });
                                let Some(count) = count else {
                                    return Ok(Next::Wait);
                                };
                                return match buffer::raw::Input::from(source).try_prefix::<{
                                    transfer::MAX_BYTES as u32
                                }>(
                                    0, count
                                ) {
                                    Ok(consumed) => Ok(Next::More(consumed)),
                                    Err(error) => Err(Error::Input(error)),
                                };
                            }
                            Err(error) => {
                                if let Err(error) = Chunks::grow(state.budget, &mut plan, error) {
                                    state.framing = Framing::Chunked(Chunks {
                                        decoder: Decoding::Trailers(plan.cancel()),
                                        pending,
                                    });
                                    return Err(error);
                                }
                            }
                        }
                    },
                    ControlFlow::Break((mut plan, count)) => loop {
                        let error = match plan.try_append() {
                            Ok(append) => match pending.finish() {
                                Ok(data) => {
                                    let owner = append.commit();
                                    let consumed = match buffer::raw::Input::from(source)
                                        .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                                    {
                                        Ok(consumed) => consumed,
                                        Err(error) => {
                                            drop(owner);
                                            drop(data);
                                            return Err(Error::Input(error));
                                        }
                                    };
                                    let fields = (!owner.is_empty())
                                        .then(|| response::Fields::admit(Shared::from(owner)));
                                    state.framing = Framing::Head;
                                    return Ok(Next::Done(
                                        consumed,
                                        data.map(response::Data::from_owner),
                                        fields,
                                    ));
                                }
                                Err(error) => {
                                    plan = append.cancel();
                                    error
                                }
                            },
                            Err(rejected) => {
                                let (retained, error) = rejected.into_parts();
                                plan = retained;
                                match Chunks::grow(state.budget, &mut plan, error) {
                                    Ok(()) => continue,
                                    Err(error) => error,
                                }
                            }
                        };
                        state.framing = Framing::Chunked(Chunks {
                            decoder: Decoding::Trailers(plan.cancel()),
                            pending,
                        });
                        return Err(error);
                    },
                }
            }
        }
    }
}
