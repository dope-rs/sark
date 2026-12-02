use o3::buffer::storage::Shared;
use std::mem::MaybeUninit;

use dope::core::io::transfer;
use o3::buffer::{self, hold, resident, storage::Owned, write::consume};
use sark_http::h1::codec::decode::{chunks, trailer};

use super::{State, output, pending, raw::Consumed, retain, state::Framing};
use crate::protocol::{Error, response};

pub(super) enum Next<'a, 'd, R> {
    Wait,
    More(Consumed<'a, R>),
    Data(Consumed<'a, R>, [Option<response::Data<'d>>; 2]),
    Done(
        Consumed<'a, R>,
        Option<response::Data<'d>>,
        Option<response::Fields<Shared<resident::State<'d>>>>,
    ),
}

pub(super) struct Chunks<'d> {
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
            .saturating_mul(retain::MAX_RESIDENT_AMPLIFICATION)
            .max(required);
        let capacity = required
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX)
            .min(maximum)
            .min(resident)
            .min(o3::buffer::raw::Policy::available(budget).max(required));
        Owned::try_allocate(&budget, capacity)
            .map_err(|error| Error::Retention(hold::Error::Resident(error.into())))
    }
}

mod raw {
    use super::*;

    impl<'d> Chunks<'d> {
        pub(in crate::protocol::codec) fn read<'a, R>(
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
                    let plan = match decoder.decode_max(source.as_ref(), output::DATA_LIMIT) {
                        Ok(plan) => plan,
                        Err(error) => {
                            state.framing = Framing::Chunked(Chunks {
                                decoder: Decoding::Body(mark),
                                pending,
                            });
                            return Err(Error::Chunk(error));
                        }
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
                                Err(error) => {
                                    state.framing = Framing::Chunked(Chunks {
                                        decoder: Decoding::Body(mark),
                                        pending,
                                    });
                                    return Err(error);
                                }
                            };
                            let trailers = match trailer.try_store(owner) {
                                Ok(trailers) => trailers,
                                Err(rejected) => {
                                    let error = Error::TrailerStore(rejected.discard());
                                    state.framing = Framing::Chunked(Chunks {
                                        decoder: Decoding::Body(mark),
                                        pending,
                                    });
                                    return Err(error);
                                }
                            };
                            let consumed =
                                match buffer::raw::Input::from(source)
                                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                                {
                                    Ok(consumed) => consumed,
                                    Err(error) => {
                                        state.framing = Framing::Chunked(Chunks {
                                            decoder: Decoding::Body(mark),
                                            pending,
                                        });
                                        return Err(Error::Input(error));
                                    }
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
                            match buffer::raw::Input::from(source)
                                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                            {
                                Ok(consumed) => Ok(Next::More(consumed)),
                                Err(error) => Err(Error::Input(error)),
                            }
                        }
                        chunks::Event::Chunk {
                            consumed: count,
                            bytes,
                            ..
                        } => {
                            let copied_len =
                                if pending.is_empty() && bytes.len() == output::DATA_LIMIT {
                                    0
                                } else {
                                    bytes.len().min(pending.remaining())
                                };
                            let (copied, tail) = bytes.split_at(copied_len);
                            let retained = if tail.is_empty() {
                                None
                            } else {
                                let start = tail.as_ptr().addr() - source.as_ref().as_ptr().addr();
                                let plan = match buffer::View::new(&*source)
                                    .try_get(start..start + tail.len())
                                {
                                    Ok(plan) => plan,
                                    Err(error) => {
                                        state.framing = Framing::Chunked(Chunks {
                                            decoder: Decoding::Body(mark),
                                            pending,
                                        });
                                        return Err(Error::Range(error));
                                    }
                                };
                                let mut owner = MaybeUninit::<Shared<resident::State<'d>>>::uninit();
                                let retained = if retain::RESPONSE.can_share(plan.len(), &plan) {
                                    R::try_retain(plan, budget, &mut owner)
                                } else {
                                    R::try_copy(plan, budget, &mut owner)
                                };
                                match retained {
                                    Ok(()) => {
                                        // SAFETY: successful Retain initialized this place exactly once.
                                        Some(unsafe { owner.assume_init() })
                                    }
                                    Err(error) => {
                                        state.framing = Framing::Chunked(Chunks {
                                            decoder: Decoding::Body(mark),
                                            pending,
                                        });
                                        return Err(Error::Retention(error));
                                    }
                                }
                            };
                            if !copied.is_empty()
                                && let Err(error) = pending.extend(state.budget, copied)
                            {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Body(mark),
                                    pending,
                                });
                                drop(retained);
                                return Err(error);
                            }
                            let consumed =
                                match buffer::raw::Input::from(source)
                                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                                {
                                    Ok(consumed) => consumed,
                                    Err(error) => {
                                        state.framing = Framing::Chunked(Chunks {
                                            decoder: Decoding::Body(mark),
                                            pending,
                                        });
                                        drop(retained);
                                        return Err(Error::Input(error));
                                    }
                                };
                            let first = pending.take_full();
                            state.framing = Framing::Chunked(Chunks {
                                decoder: Decoding::Body(decoder),
                                pending,
                            });
                            Ok(Next::Data(
                                consumed,
                                [first, retained].map(|data| data.map(response::Data::from_owner)),
                            ))
                        }
                        chunks::Event::Done {
                            consumed: count,
                            fields,
                        } => {
                            let section = fields.section();
                            let fields = if section.is_empty() {
                                None
                            } else {
                                let start =
                                    section.as_ptr().addr() - source.as_ref().as_ptr().addr();
                                let plan = match buffer::View::new(&*source)
                                    .try_get(start..start + section.len())
                                {
                                    Ok(plan) => plan,
                                    Err(error) => {
                                        state.framing = Framing::Chunked(Chunks {
                                            decoder: Decoding::Body(mark),
                                            pending,
                                        });
                                        return Err(Error::Range(error));
                                    }
                                };
                                let mut owner = MaybeUninit::<Shared<resident::State<'d>>>::uninit();
                                let retained = if retain::RESPONSE.can_share(plan.len(), &plan) {
                                    R::try_retain(plan, budget, &mut owner)
                                } else {
                                    R::try_copy(plan, budget, &mut owner)
                                };
                                match retained {
                                    Ok(()) => {
                                        // SAFETY: successful Retain initialized this place exactly once.
                                        Some(response::Fields::admit(unsafe {
                                            owner.assume_init()
                                        }))
                                    }
                                    Err(error) => {
                                        state.framing = Framing::Chunked(Chunks {
                                            decoder: Decoding::Body(mark),
                                            pending,
                                        });
                                        return Err(Error::Retention(error));
                                    }
                                }
                            };
                            let consumed =
                                match buffer::raw::Input::from(source)
                                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                                {
                                    Ok(consumed) => consumed,
                                    Err(error) => {
                                        state.framing = Framing::Chunked(Chunks {
                                            decoder: Decoding::Body(mark),
                                            pending,
                                        });
                                        drop(fields);
                                        return Err(Error::Input(error));
                                    }
                                };
                            let data = match pending.finish() {
                                Ok(data) => data,
                                Err(error) => {
                                    drop(fields);
                                    drop(pending);
                                    return Err(error);
                                }
                            };
                            state.framing = Framing::Head;
                            Ok(Next::Done(
                                consumed,
                                data.map(response::Data::from_owner),
                                fields,
                            ))
                        }
                    }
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
                    match plan.split() {
                        Err((mut plan, count)) => loop {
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
                                    if let Err(error) = Chunks::grow(state.budget, &mut plan, error)
                                    {
                                        state.framing = Framing::Chunked(Chunks {
                                            decoder: Decoding::Trailers(plan.cancel()),
                                            pending,
                                        });
                                        return Err(error);
                                    }
                                }
                            }
                        },
                        Ok((mut plan, count)) => loop {
                            let error = match plan.try_append() {
                                Ok(append) => match pending.finish() {
                                    Ok(data) => {
                                        let owner = append.commit().into_owner();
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
                                            .then(|| response::Fields::admit(Shared::<resident::State<'d>>::from(owner)));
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
}
