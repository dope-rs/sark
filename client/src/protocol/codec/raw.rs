use std::{mem, num::NonZero};

use dope::{
    core::{driver::route::Identity, io::transfer},
    manifold::client::{
        close, conn,
        session::{
            self,
            codec::{self, staging},
            response,
            turns,
        },
    },
};
use o3::buffer::{self, hold, pool, resident, write::consume::scope};
use sark_http::{
    h1::{
        framing,
        head::{self, response as head_response},
        switch,
    },
    payload::response::status::Code,
};

use crate::{
    exchange::{
        Reuse,
        net::{self, pools::entries},
        request,
    },
    protocol::{
        Error,
        response::{Data, Event, Fields, Head},
    },
    session::{Connector, Kind, route::Route},
};
use super::{
    State, Storage,
    chunks::Chunks,
    output::{self, Completion},
    retain,
    state::{Content, Framing},
};

pub(super) type Current<'s, 'd, ID, P> = Result<entries::Bound<
    's, 'd, ID, <P as Kind<'d, ID>>::Tag, <P as Kind<'d, ID>>::State,
>, net::Open>;
pub(super) type Delivery<'s, 'd, ID, P> = response::Delivery<net::Output<'s, 'd, ID, P>>;
type End<'id> = scope::End<'id, { transfer::MAX_BYTES as u32 }>;

impl<'s, 'd: 's, ID: Identity + 's, P, O>
    Connector<'s, ID, P, O>
where
    P: Kind<'d, ID>,
    P::Tag: 's,
    P::State: 's,
{
    fn current(
        &self,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
    ) -> Current<'s, 'd, ID, P>
    where
        P: Route<'d, ID>,
    {
        match current.take() {
            Some(current) => current,
            None => self.root.protocol().transport.pool.directory.try_current(ctx.conn_id),
        }
    }

    pub(super) fn failure(
        &self,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        state: &mut State<'d>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
        error: Error,
    ) -> Delivery<'s, 'd, ID, P>
    where
        P: Route<'d, ID>,
    {
        let current = self.current(current, ctx);
        ctx.request(close::Directive::reconnect(close::Reason::Protocol));
        match current {
            Ok(current) => {
                state.framing = Framing::Failed;
                response::Delivery::Prepared(net::Output::new(
                    self.root, current, [Some(Err(error)), None], Completion::Complete, None,
                ))
            }
            Err(cause) => {
                ctx.request(cause.close());
                response::Delivery::Committed
            }
        }
    }

    pub(super) fn events(
        &self,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
        events: [Option<Result<Event<'d>, Error>>; 2],
        completion: Completion,
    ) -> Delivery<'s, 'd, ID, P>
    where
        P: Route<'d, ID>,
    {
        match self.current(current, ctx) {
            Ok(current) => response::Delivery::Prepared(net::Output::new(
                self.root, current, events, completion, None,
            )),
            Err(cause) => {
                ctx.request(cause.close());
                drop(events);
                response::Delivery::Committed
            }
        }
    }

    fn head(
        &self,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        state: &mut State<'d>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
        parts: head_response::Parts,
        fields: Fields<resident::Shared<'d>>,
    ) -> Delivery<'s, 'd, ID, P>
    where
        P: Route<'d, ID>,
    {
        let current = match self.current(current, ctx) {
            Ok(current) => current,
            Err(cause) => {
                ctx.request(cause.close());
                drop(fields);
                return response::Delivery::Committed;
            }
        };
        let limits = self.root.protocol().codec.limits;
        let status = parts.status();
        let admitted = if status == Code::SWITCHING_PROTOCOLS {
            Err(Error::Transition(switch::Error::UnexpectedSwitch))
        } else {
            parts.admit().map_err(Error::Framing)
        };
        let admitted = match admitted {
            Ok(admitted) => admitted,
            Err(error) => {
                state.framing = Framing::Failed;
                return response::Delivery::Prepared(net::Output::new(
                    self.root, current, [Some(Err(error)), None], Completion::Complete, None,
                ));
            }
        };
        if status.is_info() {
            if state.informational == output::INFORMATIONAL_LIMIT {
                state.framing = Framing::Failed;
                return response::Delivery::Prepared(net::Output::new(
                    self.root, current, [Some(Err(Error::InformationalLimit)), None],
                    Completion::Complete, None,
                ));
            }
            state.informational += 1;
            return response::Delivery::Prepared(net::Output::new(
                self.root, current,
                [Some(Ok(Event::Informational(Head::new(status, admitted.coding(), fields)))), None],
                Completion::Pending, None,
            ));
        }
        state.informational = 0;
        let coding = match admitted.body() {
            framing::ResponseBody::None | framing::ResponseBody::Empty(_) => {
                head_response::Coding::None
            }
            _ => admitted.coding(),
        };
        let completion = match admitted.body() {
            framing::ResponseBody::None | framing::ResponseBody::Fixed(0)
            | framing::ResponseBody::Empty(framing::Empty::Fixed) => Completion::Complete,
            framing::ResponseBody::Fixed(len) if len > limits.body_bytes() => {
                state.framing = Framing::Failed;
                return response::Delivery::Prepared(net::Output::new(
                    self.root, current, [Some(Err(Error::BodyLimit)), None], Completion::Complete, None,
                ));
            }
            framing::ResponseBody::Fixed(len) => {
                state.framing = Framing::Sized {
                    remaining: NonZero::<usize>::MIN.saturating_add(len - 1),
                };
                Completion::Pending
            }
            framing::ResponseBody::Chunked => {
                state.framing = Framing::Chunked(Chunks::new(limits.body_bytes()));
                Completion::Pending
            }
            framing::ResponseBody::UntilEof => {
                state.framing = Framing::UntilEof {
                    received: 0,
                    content: Content::Allowed,
                };
                Completion::Pending
            }
            framing::ResponseBody::Empty(framing::Empty::Chunked) => {
                state.framing = Framing::Chunked(Chunks::new(0));
                Completion::Pending
            }
            framing::ResponseBody::Empty(framing::Empty::UntilEof) => {
                state.framing = Framing::UntilEof {
                    received: 0,
                    content: Content::Forbidden,
                };
                Completion::Pending
            }
        };
        response::Delivery::Prepared(net::Output::new(
            self.root, current,
            [Some(Ok(Event::Head(Head::new(status, coding, fields)))), None],
            completion, Some(admitted.control()),
        ))
    }
}

fn retain_prefix<'id, 'd, R: buffer::Cursor + hold::raw::Retain<'d>>(
    input: &codec::Input<'id, '_, 'd, R>,
    take: NonZero<usize>,
) -> Result<(resident::Shared<'d>, End<'id>), Error> {
    let (data, consumed) = input.try_prefix(0, take).map_err(Error::Input)?;
    let data = data.bind(retain::RESPONSE).try_into().map_err(Error::Retention)?;
    Ok((data, consumed))
}

pub(super) fn more<'id, R: buffer::Cursor, T>(
    input: &codec::Input<'id, '_, '_, R>,
    consumed: Option<End<'id>>,
) -> codec::Parse<'id, T> {
    match input.need_more(consumed) {
        Some(need) => codec::Parse::More(need),
        None => codec::Parse::CapacityExhausted,
    }
}

impl<'s, 'd: 's, ID: Identity + 's, P, O>
    session::Stored<'d, ID> for Connector<'s, ID, P, O>
where
    P: Route<'d, ID>,
    P::Tag: 's, P::State: 's,
{
    type Delivery = Delivery<'s, 'd, ID, P>;

    fn blocked(&self, _: conn::Id<'d, ID>, _: &mut State<'d>) -> session::Blocking {
        session::Blocking::Unsupported
    }

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, ID>,
        storage: &mut Storage<S>,
        state: &mut State<'d>,
        budget: &resident::Budget<'d>,
        limit: staging::Limit,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
    ) -> codec::Step<Self::Delivery>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let limits = self.root.protocol().codec.limits;
        let mut current = None;
        match mem::replace(&mut state.framing, Framing::Head) {
            Framing::Failed => {
                state.framing = Framing::Failed;
                codec::Input::wait(&storage.source, budget, limit, None)
            }
            Framing::Head => {
                if storage.head.is_none() && !storage.source.as_ref().is_empty() {
                    let pool = &self.root.protocol().transport.pool;
                    let found = pool.directory.try_current(ctx.conn_id);
                    let request = found.as_ref().ok().and_then(|current| {
                        pool.lane(current.position())
                            .front_tag(ctx.region()).copied().map(request::Kind::transition)
                    });
                    current = Some(found);
                    if let Some(request) = request {
                        storage.head = Some(head_response::raw::State::new(request, limits.head()));
                    }
                }
                let Some(head) = storage.head.take() else {
                    if storage.source.as_ref().is_empty() {
                        return codec::Input::wait(&storage.source, budget, limit, None);
                    }
                    return codec::Step::rejected(self.failure(
                        &mut current, state, ctx, Error::UnsolicitedResponse,
                    ));
                };
                // The same codec owns the stable source and resets this scanner before destructive edits.
                let parts = match unsafe { head.scan_from(storage.source.as_ref()) } {
                    Ok((_, Some(parts))) => parts,
                    Ok((head, None)) => {
                        storage.head = Some(head);
                        return codec::Input::wait(&storage.source, budget, limit, None);
                    }
                    Err(error) => {
                        let error = match error {
                            head::ParseError::Boundary(error) => Error::HeadLimit(error),
                            error => Error::Head(error),
                        };
                        return codec::Step::rejected(self.failure(&mut current, state, ctx, error));
                    }
                };
                codec::Input::commit(&mut storage.source, budget, limit, |input| {
                    let count = NonZero::<usize>::MIN
                        .saturating_add(parts.wire_len().get() as usize - 1);
                    let consumed = match input.try_consumed(count) {
                        Ok(consumed) => consumed,
                        Err(error) => {
                            return Err(self.failure(&mut current, state, ctx, Error::Input(error)));
                        }
                    };
                    let span = parts.fields();
                    let fields = match input.try_plan(span.start()..span.end()) {
                        Ok(fields) => fields,
                        Err(error) => {
                            return Err(self.failure(&mut current, state, ctx, Error::Range(error)));
                        }
                    };
                    let fields = match fields.bind(retain::RESPONSE).try_into() {
                        Ok(fields) => Fields::admit(fields),
                        Err(error) => {
                            return Err(self.failure(&mut current, state, ctx, Error::Retention(error)));
                        }
                    };
                    Ok(codec::Parse::Item {
                        head: self.head(&mut current, state, ctx, parts, fields), consumed,
                    })
                })
            }
            Framing::Sized { remaining: left } => {
                state.framing = Framing::Sized { remaining: left };
                codec::Input::commit(&mut storage.source, budget, limit, |input| {
                    let Some(len) = NonZero::new(input.len()) else {
                        return Ok(more(&input, None));
                    };
                    if len.get() < output::DATA_LIMIT && len < left {
                        return Ok(more(&input, None));
                    }
                    let take = len
                        .min(left)
                        .min(NonZero::<usize>::MIN.saturating_add(output::DATA_LIMIT - 1));
                    let rest = NonZero::new(left.get() - take.get());
                    let (data, consumed) = match retain_prefix(&input, take) {
                        Ok(retained) => retained,
                        Err(error) => {
                            return Err(self.failure(&mut current, state, ctx, error));
                        }
                    };
                    state.framing = match rest {
                        Some(remaining) => Framing::Sized { remaining },
                        None => Framing::Head,
                    };
                    let completion = if rest.is_none() {
                        Completion::Complete
                    } else {
                        Completion::Pending
                    };
                    Ok(codec::Parse::Item {
                        head: self.events(&mut current, ctx,
                            [Some(Ok(Event::Data(Data::from_owner(data)))), None], completion),
                        consumed,
                    })
                })
            }
            Framing::UntilEof { received, content } => {
                state.framing = Framing::UntilEof { received, content };
                codec::Input::commit(&mut storage.source, budget, limit, |input| {
                    if matches!(content, Content::Forbidden) && !input.is_empty() {
                        return Err(self.failure(&mut current, state, ctx, Error::ForbiddenContent));
                    }
                    if received.checked_add(input.len()).is_none_or(|n| n > limits.body_bytes()) {
                        return Err(self.failure(&mut current, state, ctx, Error::BodyLimit));
                    }
                    if input.len() < output::DATA_LIMIT {
                        return Ok(more(&input, None));
                    }
                    let (data, consumed) = match retain_prefix(
                        &input, NonZero::<usize>::MIN.saturating_add(output::DATA_LIMIT - 1),
                    ) {
                        Ok(retained) => retained,
                        Err(error) => {
                            return Err(self.failure(&mut current, state, ctx, error));
                        }
                    };
                    state.framing = Framing::UntilEof {
                        received: received + output::DATA_LIMIT,
                        content,
                    };
                    Ok(codec::Parse::Item {
                        head: self.events(&mut current, ctx,
                            [Some(Ok(Event::Data(Data::from_owner(data)))), None], Completion::Pending),
                        consumed,
                    })
                })
            }
            Framing::Chunked(chunks) => codec::Input::commit(
                &mut storage.source, budget, limit,
                |input| self.chunks(&mut current, state, ctx, chunks, &input),
            ),
        }
    }

    fn finish<S>(
        &mut self,
        input: &mut (Storage<S>, State<'d>),
        budget: &resident::Budget<'d>,
        limit: staging::Limit,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
    ) -> Result<codec::Finish<Self::Delivery>, Self::Delivery>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let (storage, state) = input;
        let limit_bytes = self.root.protocol().codec.limits.body_bytes();
        codec::Input::with(&storage.source, budget, limit, |input| {
            let mut current = None;
            let (received, content) = match &state.framing {
                Framing::Failed => return Ok(codec::Finish::Empty),
                Framing::UntilEof { received, content } => (*received, *content),
                Framing::Sized { .. } => {
                    return Err(self.failure(&mut current, state, ctx, Error::IncompleteBody));
                }
                Framing::Chunked(_) => {
                    return Err(self.failure(&mut current, state, ctx, Error::IncompleteChunked));
                }
                Framing::Head if input.is_empty() => return Ok(codec::Finish::Empty),
                Framing::Head => {
                    return Err(self.failure(&mut current, state, ctx, Error::IncompleteHead));
                }
            };
            if matches!(content, Content::Forbidden) && !input.is_empty() {
                return Err(self.failure(&mut current, state, ctx, Error::ForbiddenContent));
            }
            if received.checked_add(input.len()).is_none_or(|n| n > limit_bytes) {
                return Err(self.failure(&mut current, state, ctx, Error::BodyLimit));
            }
            let data = if input.is_empty() {
                None
            } else {
                let bytes = match input.try_plan(0..input.len()) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        return Err(self.failure(&mut current, state, ctx, Error::Range(error)));
                    }
                };
                match bytes.bind(retain::RESPONSE).try_into() {
                    Ok(bytes) => Some(Ok(Event::Data(Data::from_owner(bytes)))),
                    Err(error) => {
                        return Err(self.failure(&mut current, state, ctx, Error::Retention(error)));
                    }
                }
            };
            state.framing = Framing::Head;
            Ok(codec::Finish::Item(self.events(
                &mut current,
                ctx,
                [data, None],
                Completion::Complete,
            )))
        })
    }
}
