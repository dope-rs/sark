use dope::{
    core::driver::route::Identity,
    manifold::client::session::{codec, turns},
};
use o3::buffer::{
    self, hold, hold::scope::Bound, pool, resident, storage::Owned, write::consume,
};
use sark_http::h1::codec::decode::{chunks, trailer};

use crate::{
    exchange::Reuse,
    protocol::{Error, response},
    session::{Connector, Kind, route::Route},
};
use super::{
    State,
    output::{self, Completion},
    pending,
    raw::{Current, Delivery, more},
    retain,
    state::Framing,
};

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
        plan.try_grow(owner).map_err(|rejected| Error::TrailerStore(rejected.discard()))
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
            .min(budget.available().max(required));
        Owned::try_allocate(&budget, capacity)
            .map_err(|error| Error::Retention(hold::Error::Resident(error)))
    }
}

impl<'s, 'd: 's, ID: Identity + 's, P, O>
    Connector<'s, ID, P, O>
where
    P: Kind<'d, ID>,
    P::Tag: 's,
    P::State: 's,
{
    pub(super) fn chunks<'id, 'input, R: buffer::Cursor + hold::raw::Retain<'d>>(
        &self,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        state: &mut State<'d>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
        chunks: Chunks<'d>,
        input: &codec::Input<'id, 'input, 'd, R>,
    ) -> Result<codec::Parse<'id, Delivery<'s, 'd, ID, P>>, Delivery<'s, 'd, ID, P>>
    where
        P: Route<'d, ID>,
    {
        let Chunks {
            decoder,
            mut pending,
        } = chunks;
        match decoder {
            Decoding::Body(mut decoder) => {
                let mark = decoder;
                let plan = match decoder.decode_max(input.as_slice(), output::DATA_LIMIT) {
                    Ok(plan) => plan,
                    Err(error) => {
                        state.framing = Framing::Chunked(Chunks {
                            decoder: Decoding::Body(mark),
                            pending,
                        });
                        return Err(self.failure(current, state, ctx, Error::Chunk(error)));
                    }
                };
                let event = match plan.into_trailer() {
                    Ok(trailer) => {
                        let consumed = match input.try_consumed(trailer.consumed()) {
                            Ok(consumed) => consumed,
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Body(mark),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, Error::Input(error)));
                            }
                        };
                        state.framing = Framing::Failed;
                        let owner = match Chunks::allocate(state.budget, trailer.len(), trailer::Pending::CAPACITY) {
                            Ok(owner) => owner,
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Body(mark),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, error));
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
                                return Err(self.failure(current, state, ctx, error));
                            }
                        };
                        state.framing = Framing::Chunked(Chunks {
                            decoder: Decoding::Trailers(trailers),
                            pending,
                        });
                        return Ok(more(input, Some(consumed)));
                    }
                    Err(plan) => plan.commit(&mut decoder),
                };
                match event {
                    chunks::Event::NeedMore(consumed) => {
                        let consumed = match consumed.map(|count| input.try_consumed(count)).transpose() {
                            Ok(consumed) => consumed,
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Body(mark),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, Error::Input(error)));
                            }
                        };
                        state.framing = Framing::Chunked(Chunks {
                            decoder: Decoding::Body(decoder),
                            pending,
                        });
                        Ok(more(input, consumed))
                    }
                    chunks::Event::Chunk { consumed, bytes, .. } => {
                        let consumed = match input.try_consumed(consumed) {
                            Ok(consumed) => consumed,
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Body(mark),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, Error::Input(error)));
                            }
                        };
                        let count = if pending.is_empty() && bytes.len() == output::DATA_LIMIT {
                            0
                        } else {
                            bytes.len().min(pending.remaining())
                        };
                        let (copied, tail) = bytes.split_at(count);
                        let tail = if tail.is_empty() {
                            None
                        } else {
                            let start = tail.as_ptr().addr() - input.as_ptr().addr();
                            match input.try_plan(start..start + tail.len()) {
                                Ok(tail) => Some(tail.bind(retain::RESPONSE)),
                                Err(error) => {
                                    state.framing = Framing::Chunked(Chunks {
                                        decoder: Decoding::Body(mark),
                                        pending,
                                    });
                                    return Err(self.failure(current, state, ctx, Error::Range(error)));
                                }
                            }
                        };
                        state.framing = Framing::Failed;
                        let retained = match tail.map(Bound::try_into).transpose() {
                            Ok(retained) => retained,
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Body(mark),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, Error::Retention(error)));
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
                            return Err(self.failure(current, state, ctx, error));
                        }
                        let first = pending.take_full();
                        state.framing = Framing::Chunked(Chunks {
                            decoder: Decoding::Body(decoder),
                            pending,
                        });
                        let events = [first, retained].map(|data| {
                            data.map(|data| Ok(response::Event::Data(response::Data::from_owner(data))))
                        });
                        Ok(codec::Parse::Item {
                            head: self.events(current, ctx, events, Completion::Pending),
                            consumed,
                        })
                    }
                    chunks::Event::Done { consumed, fields } => {
                        let consumed = match input.try_consumed(consumed) {
                            Ok(consumed) => consumed,
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Body(mark),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, Error::Input(error)));
                            }
                        };
                        let section = fields.section();
                        let fields = if section.is_empty() {
                            None
                        } else {
                            let start = section.as_ptr().addr() - input.as_ptr().addr();
                            match input.try_plan(start..start + section.len()) {
                                Ok(fields) => Some(fields.bind(retain::RESPONSE)),
                                Err(error) => {
                                    state.framing = Framing::Chunked(Chunks {
                                        decoder: Decoding::Body(mark),
                                        pending,
                                    });
                                    return Err(self.failure(current, state, ctx, Error::Range(error)));
                                }
                            }
                        };
                        state.framing = Framing::Failed;
                        let fields = match fields.map(Bound::try_into).transpose() {
                            Ok(fields) => fields.map(response::Fields::admit),
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Body(mark),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, Error::Retention(error)));
                            }
                        };
                        let data = match pending.finish() {
                            Ok(data) => data,
                            Err(error) => {
                                drop(fields);
                                drop(pending);
                                return Err(self.failure(current, state, ctx, error));
                            }
                        };
                        state.framing = Framing::Head;
                        let events = [
                            data.map(|data| Ok(response::Event::Data(response::Data::from_owner(data)))),
                            fields.map(|fields| Ok(response::Event::Trailers(fields))),
                        ];
                        Ok(codec::Parse::Item {
                            head: self.events(current, ctx, events, Completion::Complete),
                            consumed,
                        })
                    }
                }
            }
            Decoding::Trailers(trailers) => {
                let plan = match trailers.prepare(input.as_slice()) {
                    Ok(plan) => plan,
                    Err(rejected) => {
                        let (trailers, error) = rejected.into_parts();
                        state.framing = Framing::Chunked(Chunks {
                            decoder: Decoding::Trailers(trailers),
                            pending,
                        });
                        return Err(self.failure(current, state, ctx, Error::Trailer(error)));
                    }
                };
                match plan.split() {
                    Err((mut plan, count)) => {
                        let consumed = match count.map(|count| input.try_consumed(count)).transpose() {
                            Ok(consumed) => consumed,
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Trailers(plan.cancel()),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, Error::Input(error)));
                            }
                        };
                        state.framing = Framing::Failed;
                        loop {
                            match plan.try_append() {
                                Ok(()) => {
                                    state.framing = Framing::Chunked(Chunks {
                                        decoder: Decoding::Trailers(plan.cancel()), pending,
                                    });
                                    return Ok(more(input, consumed));
                                }
                                Err(error) => if let Err(error) = Chunks::grow(state.budget, &mut plan, error) {
                                    state.framing = Framing::Chunked(Chunks {
                                        decoder: Decoding::Trailers(plan.cancel()), pending,
                                    });
                                    return Err(self.failure(current, state, ctx, error));
                                },
                            }
                        }
                    }
                    Ok((mut plan, count)) => {
                        let consumed = match input.try_consumed(count) {
                            Ok(consumed) => consumed,
                            Err(error) => {
                                state.framing = Framing::Chunked(Chunks {
                                    decoder: Decoding::Trailers(plan.cancel()),
                                    pending,
                                });
                                return Err(self.failure(current, state, ctx, Error::Input(error)));
                            }
                        };
                        state.framing = Framing::Failed;
                        loop {
                            let error = match plan.try_append() {
                                Ok(append) => match pending.finish() {
                                    Ok(data) => {
                                        let owner = append.commit().into_owner();
                                        let fields = (!owner.is_empty()).then(|| response::Fields::admit(owner.freeze()));
                                        state.framing = Framing::Head;
                                        let events = [
                                            data.map(|data| Ok(response::Event::Data(response::Data::from_owner(data)))),
                                            fields.map(|fields| Ok(response::Event::Trailers(fields))),
                                        ];
                                        return Ok(codec::Parse::Item {
                                            head: self.events(current, ctx, events, Completion::Complete),
                                            consumed,
                                        });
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
                                decoder: Decoding::Trailers(plan.cancel()), pending,
                            });
                            return Err(self.failure(current, state, ctx, error));
                        }
                    }
                }
            }
        }
    }
}
