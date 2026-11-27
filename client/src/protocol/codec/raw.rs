use std::{mem, num::NonZero};

use dope::{
    core::{
        driver::{route::Identity, schedule},
        io::transfer,
    },
    manifold::client::{
        close, conn,
        session::{self, codec, response, response::flow::Policy as _, turns},
    },
};
use o3::buffer::{self, hold, pool, resident, segments, storage};
use sark_http::{
    h1::{
        framing,
        head::{self, response as head_response},
        switch,
    },
    payload::response::status::Code,
};

use super::{
    Codec, State, Storage,
    chunks::{self, Chunks, Next},
    output::{self, Completion},
    retain,
    state::{Content, Framing},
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

pub(super) type Consumed<'a, R> =
    buffer::Input<&'a mut R, buffer::Prefix<{ transfer::MAX_BYTES as u32 }>>;

pub(super) enum End<'d> {
    Empty,
    Complete(Option<Data<'d>>),
}

impl Codec {
    fn read_head<'a, 'd, R>(
        &self,
        storage: &'a mut Storage<R>,
        budget: &resident::Budget<'d>,
    ) -> Result<
        Option<(
            Consumed<'a, R>,
            head_response::Parts,
            Fields<resident::Shared<'d>>,
        )>,
        Error,
    >
    where
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let Some(head) = storage.head.take() else {
            return if storage.source.as_ref().is_empty() {
                Ok(None)
            } else {
                Err(Error::UnsolicitedResponse)
            };
        };
        // The same codec owns the stable source and resets this scanner before destructive edits.
        let parts = match unsafe { head.scan_from(storage.source.as_ref()) } {
            Ok((_, Some(parts))) => parts,
            Ok((head, None)) => {
                storage.head = Some(head);
                return Ok(None);
            }
            Err(error) => {
                return Err(match error {
                    head::ParseError::Boundary(error) => Error::HeadLimit(error),
                    error => Error::Head(error),
                });
            }
        };
        let count = NonZero::<usize>::MIN.saturating_add(parts.wire_len().get() as usize - 1);
        let consumed = buffer::Input::from(&mut storage.source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
            .map_err(Error::Input)?;
        let span = parts.fields();
        let fields = consumed
            .try_plan(budget, span.start()..span.end())
            .map_err(Error::Range)?;
        let fields = fields
            .bind(retain::RESPONSE)
            .try_into()
            .map_err(Error::Retention)?;
        Ok(Some((consumed, parts, Fields::admit(fields))))
    }

    fn admit_head<'d>(
        &self,
        state: &mut State<'d>,
        parts: head_response::Parts,
        fields: Fields<resident::Shared<'d>>,
    ) -> Result<(Event<'d>, Completion, Option<framing::Control>), Error> {
        let status = parts.status();
        if status == Code::SWITCHING_PROTOCOLS {
            return Err(Error::Transition(switch::Error::UnexpectedSwitch));
        }
        let admitted = parts.admit().map_err(Error::Framing)?;
        if status.is_info() {
            if state.informational == output::INFORMATIONAL_LIMIT {
                return Err(Error::InformationalLimit);
            }
            state.informational += 1;
            return Ok((
                Event::Informational(Head::new(status, admitted.coding(), fields)),
                Completion::Pending,
                None,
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
            framing::ResponseBody::None
            | framing::ResponseBody::Fixed(0)
            | framing::ResponseBody::Empty(framing::Empty::Fixed) => Completion::Complete,
            framing::ResponseBody::Fixed(len) if len > self.limits.body_bytes() => {
                return Err(Error::BodyLimit);
            }
            framing::ResponseBody::Fixed(len) => {
                state.framing = Framing::Sized {
                    remaining: NonZero::<usize>::MIN.saturating_add(len - 1),
                };
                Completion::Pending
            }
            framing::ResponseBody::Chunked => {
                state.framing = Framing::Chunked(Chunks::new(self.limits.body_bytes()));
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
        Ok((
            Event::Head(Head::new(status, coding, fields)),
            completion,
            Some(admitted.control()),
        ))
    }

    fn sized<'a, 'd, R>(
        &self,
        state: &mut State<'d>,
        source: &'a mut R,
        budget: &resident::Budget<'d>,
        left: NonZero<usize>,
    ) -> Result<Option<(Consumed<'a, R>, Data<'d>, Completion)>, Error>
    where
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        state.framing = Framing::Sized { remaining: left };
        let Some(len) = NonZero::new(source.as_ref().len()) else {
            return Ok(None);
        };
        if len.get() < output::DATA_LIMIT && len < left {
            return Ok(None);
        }
        let take = len
            .min(left)
            .min(NonZero::<usize>::MIN.saturating_add(output::DATA_LIMIT - 1));
        let rest = NonZero::new(left.get() - take.get());
        let (data, consumed) = retain_prefix(source, budget, take)?;
        state.framing = match rest {
            Some(remaining) => Framing::Sized { remaining },
            None => Framing::Head,
        };
        let completion = if rest.is_none() {
            Completion::Complete
        } else {
            Completion::Pending
        };
        Ok(Some((consumed, Data::from_owner(data), completion)))
    }

    fn until_eof<'a, 'd, R>(
        &self,
        state: &mut State<'d>,
        source: &'a mut R,
        budget: &resident::Budget<'d>,
        received: usize,
        content: Content,
    ) -> Result<Option<(Consumed<'a, R>, Data<'d>)>, Error>
    where
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        state.framing = Framing::UntilEof { received, content };
        let len = source.as_ref().len();
        if matches!(content, Content::Forbidden) && len != 0 {
            return Err(Error::ForbiddenContent);
        }
        if received
            .checked_add(len)
            .is_none_or(|n| n > self.limits.body_bytes())
        {
            return Err(Error::BodyLimit);
        }
        if len < output::DATA_LIMIT {
            return Ok(None);
        }
        let (data, consumed) = retain_prefix(
            source,
            budget,
            NonZero::<usize>::MIN.saturating_add(output::DATA_LIMIT - 1),
        )?;
        state.framing = Framing::UntilEof {
            received: received + output::DATA_LIMIT,
            content,
        };
        Ok(Some((consumed, Data::from_owner(data))))
    }

    fn end<'d, R>(
        &self,
        storage: &Storage<R>,
        state: &mut State<'d>,
        budget: &resident::Budget<'d>,
    ) -> Result<End<'d>, Error>
    where
        R: buffer::Cursor + hold::raw::Retain<'d>,
    {
        let bytes = storage.source.as_ref();
        let (received, content) = match &state.framing {
            Framing::UntilEof { received, content } => (*received, *content),
            Framing::Sized { .. } => return Err(Error::IncompleteBody),
            Framing::Chunked(_) => return Err(Error::IncompleteChunked),
            Framing::Head if bytes.is_empty() => return Ok(End::Empty),
            Framing::Head => return Err(Error::IncompleteHead),
        };
        if matches!(content, Content::Forbidden) && !bytes.is_empty() {
            return Err(Error::ForbiddenContent);
        }
        if received
            .checked_add(bytes.len())
            .is_none_or(|n| n > self.limits.body_bytes())
        {
            return Err(Error::BodyLimit);
        }
        let data = if bytes.is_empty() {
            None
        } else {
            let bytes = hold::scope::Deferred::try_plan(&storage.source, budget, 0..bytes.len())
                .map_err(Error::Range)?;
            Some(Data::from_owner(
                bytes
                    .bind(retain::RESPONSE)
                    .try_into()
                    .map_err(Error::Retention)?,
            ))
        };
        state.framing = Framing::Head;
        Ok(End::Complete(data))
    }

    pub fn complete<'a, 'd>(
        &self,
        method: sark_http::payload::response::Method,
        source: storage::Shared,
        budget: resident::Budget<'d>,
        pool: &'a segments::source::ContiguousPool<'d>,
    ) -> Result<crate::reply::Scoped<'a, 'd>, crate::Error> {
        use crate::protocol::response::Event;
        use std::ops::ControlFlow;

        let mut state = State::new(budget);
        let mut storage = Storage { source, head: None };
        let mut assembly = crate::reply::assembly::Assembly::new(pool);
        let mut body = loop {
            if storage.head.is_none() && !storage.source.as_ref().is_empty() {
                storage.head = Some(head_response::raw::State::new(method, self.limits.head()));
            }
            let Some((consumed, parts, fields)) = self
                .read_head(&mut storage, &budget)
                .map_err(crate::Error::Protocol)?
            else {
                self.end(&storage, &mut state, &budget)
                    .map_err(crate::Error::Protocol)?;
                storage.head = None;
                storage.source.clear();
                return Err(assembly.missing());
            };
            let admitted = self.admit_head(&mut state, parts, fields);
            consumed.commit();
            let (event, _, _) = admitted.map_err(crate::Error::Protocol)?;
            match assembly.accept(event)? {
                ControlFlow::Continue(next) => assembly = next,
                ControlFlow::Break(body) => break body,
            }
        };

        loop {
            match std::mem::replace(&mut state.framing, Framing::Head) {
                Framing::Head => {
                    if storage.head.is_none() && !storage.source.as_ref().is_empty() {
                        storage.head =
                            Some(head_response::raw::State::new(method, self.limits.head()));
                    }
                    if let Some((consumed, parts, fields)) = self
                        .read_head(&mut storage, &budget)
                        .map_err(crate::Error::Protocol)?
                    {
                        let admitted = self.admit_head(&mut state, parts, fields);
                        consumed.commit();
                        let (event, _, _) = admitted.map_err(crate::Error::Protocol)?;
                        body.accept(event)?;
                        continue;
                    }
                }
                Framing::Sized { remaining } => {
                    if let Some((consumed, data, _)) = self
                        .sized(&mut state, &mut storage.source, &budget, remaining)
                        .map_err(crate::Error::Protocol)?
                    {
                        consumed.commit();
                        body.accept(Event::Data(data))?;
                        continue;
                    }
                }
                Framing::Chunked(chunks) => {
                    match chunks
                        .read(&mut state, &mut storage.source, &budget)
                        .map_err(crate::Error::Protocol)?
                    {
                        Next::Wait(_) => {}
                        Next::More(consumed) => {
                            consumed.commit();
                            continue;
                        }
                        Next::Data(consumed, data) => {
                            consumed.commit();
                            for data in data.into_iter().flatten() {
                                body.accept(Event::Data(data))?;
                            }
                            continue;
                        }
                        Next::Done(consumed, data, trailers) => {
                            consumed.commit();
                            if let Some(data) = data {
                                body.accept(Event::Data(data))?;
                            }
                            if let Some(trailers) = trailers {
                                body.accept(Event::Trailers(trailers))?;
                            }
                            continue;
                        }
                    }
                }
                Framing::UntilEof { received, content } => {
                    if let Some((consumed, data)) = self
                        .until_eof(&mut state, &mut storage.source, &budget, received, content)
                        .map_err(crate::Error::Protocol)?
                    {
                        consumed.commit();
                        body.accept(Event::Data(data))?;
                        continue;
                    }
                }
            }
            let ended = self
                .end(&storage, &mut state, &budget)
                .map_err(crate::Error::Protocol)?;
            storage.head = None;
            storage.source.clear();
            match ended {
                End::Empty => {}
                End::Complete(data) => {
                    if let Some(data) = data {
                        body.accept(Event::Data(data))?;
                    }
                }
            }
            return Ok(body.finish());
        }
    }
}

fn retain_prefix<'a, 'd, R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume>(
    source: &'a mut R,
    budget: &resident::Budget<'d>,
    take: NonZero<usize>,
) -> Result<(resident::Shared<'d>, Consumed<'a, R>), Error> {
    let consumed = buffer::Input::from(source)
        .try_prefix(0, take)
        .map_err(Error::Input)?;
    let data = consumed
        .defer(budget)
        .bind(retain::RESPONSE)
        .try_into()
        .map_err(Error::Retention)?;
    Ok((data, consumed))
}

pub(super) type Current<'s, 'd, ID, P> = Result<
    entries::Bound<'s, 'd, ID, <P as Kind<'d, ID>>::Tag, <P as Kind<'d, ID>>::State>,
    net::Open,
>;

impl<'s, 'd: 's, ID: Identity + 's, P, O> Connector<'s, ID, P, O>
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
            None => self
                .root
                .protocol()
                .transport
                .pool
                .directory
                .try_current(ctx.conn_id),
        }
    }

    fn failed_current(
        &self,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        state: &mut State<'d>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
    ) -> Option<entries::Bound<'s, 'd, ID, P::Tag, P::State>>
    where
        P: Route<'d, ID>,
    {
        let current = self.current(current, ctx);
        ctx.request(close::Directive::reconnect(close::Reason::Protocol));
        match current {
            Ok(current) => {
                state.framing = Framing::Head;
                Some(current)
            }
            Err(cause) => {
                ctx.request(cause.close());
                None
            }
        }
    }

    fn reject<R>(
        &self,
        input: &mut codec::mode::Ingress<'d, Codec, R>,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
        error: Error,
    ) -> codec::Step<response::Direct>
    where
        P: Route<'d, ID>,
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let (_, state) = input.parts();
        match self.failed_current(current, state, ctx) {
            Some(current) => {
                input.direct();
                net::publish(
                    self.root,
                    &current,
                    [Some(Err(error))],
                    Completion::Complete,
                    None,
                    ctx,
                );
            }
            None => {
                drop(error);
                input.direct();
            }
        }
        codec::Step::rejected(response::Direct::Committed)
    }
}

impl<'s, 'd: 's, ID: Identity + 's, P, O> session::Parser<'d, ID> for Connector<'s, ID, P, O>
where
    P: Route<'d, ID>,
    P::Tag: 's,
    P::State: 's,
{
    type Response = response::Immediate;

    fn decode<R>(
        &mut self,
        _: conn::Id<'d, ID>,
        input: &mut codec::mode::Ingress<'d, Codec, R>,
        budget: &resident::Budget<'d>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
    ) -> codec::Step<response::Direct>
    where
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let codec = &self.root.protocol().codec;
        let limit = input.limit();
        let mut current = None;
        let next = 'parse: {
            let (storage, state) = input.parts();
            let data = match mem::replace(&mut state.framing, Framing::Head) {
                Framing::Head => {
                    if storage.head.is_none() && !storage.source.as_ref().is_empty() {
                        let pool = &self.root.protocol().transport.pool;
                        let found = pool.directory.try_current(ctx.conn_id);
                        let request = found.as_ref().ok().and_then(|current| {
                            pool.lane(current.position())
                                .front_tag(ctx.region())
                                .copied()
                                .map(request::Kind::transition)
                        });
                        current = Some(found);
                        if let Some(request) = request {
                            storage.head =
                                Some(head_response::raw::State::new(request, codec.limits.head()));
                        }
                    }
                    let (consumed, parts, fields) = match codec.read_head(storage, budget) {
                        Ok(Some(head)) => head,
                        Ok(None) => break 'parse codec::Step::wait(&storage.source, limit, None),
                        Err(error) => return self.reject(input, &mut current, ctx, error),
                    };
                    let current = match self.current(&mut current, ctx) {
                        Ok(current) => current,
                        Err(cause) => {
                            ctx.request(cause.close());
                            drop(fields);
                            break 'parse codec::Step::item(consumed, response::Direct::Committed);
                        }
                    };
                    let (event, completion, control) = match codec.admit_head(state, parts, fields)
                    {
                        Ok((event, completion, control)) => (Ok(event), completion, control),
                        Err(error) => (Err(error), Completion::Complete, None),
                    };
                    let next = codec::Step::item(consumed, response::Direct::Committed);
                    input.direct();
                    net::publish(self.root, &current, [Some(event)], completion, control, ctx);
                    return next;
                }
                Framing::Sized { remaining } => {
                    codec.sized(state, &mut storage.source, budget, remaining)
                }
                Framing::UntilEof { received, content } => codec
                    .until_eof(state, &mut storage.source, budget, received, content)
                    .map(|data| data.map(|(consumed, data)| (consumed, data, Completion::Pending))),
                Framing::Chunked(chunks) => {
                    let (consumed, events, completion) =
                        match chunks.read(state, &mut storage.source, budget) {
                            Ok(chunks::Next::Wait(source)) => {
                                break 'parse codec::Step::wait(source, limit, None);
                            }
                            Ok(chunks::Next::More(consumed)) => {
                                break 'parse codec::Step::more(consumed, limit);
                            }
                            Ok(chunks::Next::Data(consumed, data)) => (
                                consumed,
                                data.map(|data| data.map(|data| Ok(Event::Data(data)))),
                                Completion::Pending,
                            ),
                            Ok(chunks::Next::Done(consumed, data, fields)) => (
                                consumed,
                                [
                                    data.map(|data| Ok(Event::Data(data))),
                                    fields.map(|fields| Ok(Event::Trailers(fields))),
                                ],
                                Completion::Complete,
                            ),
                            Err(error) => return self.reject(input, &mut current, ctx, error),
                        };
                    let current = match self.current(&mut current, ctx) {
                        Ok(current) => current,
                        Err(cause) => {
                            ctx.request(cause.close());
                            drop(events);
                            break 'parse codec::Step::item(consumed, response::Direct::Committed);
                        }
                    };
                    let next = codec::Step::item(consumed, response::Direct::Committed);
                    input.direct();
                    net::publish(self.root, &current, events, completion, None, ctx);
                    return next;
                }
            };
            let (consumed, data, completion) = match data {
                Ok(Some(data)) => data,
                Ok(None) => break 'parse codec::Step::wait(&storage.source, limit, None),
                Err(error) => return self.reject(input, &mut current, ctx, error),
            };
            let current = match self.current(&mut current, ctx) {
                Ok(current) => current,
                Err(cause) => {
                    ctx.request(cause.close());
                    drop(data);
                    break 'parse codec::Step::item(consumed, response::Direct::Committed);
                }
            };
            let next = codec::Step::item(consumed, response::Direct::Committed);
            input.direct();
            net::publish(
                self.root,
                &current,
                [Some(Ok(Event::Data(data)))],
                completion,
                None,
                ctx,
            );
            return next;
        };
        input.direct();
        next
    }

    fn decode_eof<R>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Codec, R>,
        budget: &resident::Budget<'d>,
        flow: &mut response::flow::State,
        _: &mut schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, Reuse, pool::Cursor, ID>,
    ) -> codec::Run
    where
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let codec = &self.root.protocol().codec;
        let (storage, state) = input.parts();
        let mut current = None;
        match codec.end(storage, state, budget) {
            Ok(End::Empty) => {
                input.clear(codec);
                flow.record(true, response::flow::Record::Done);
                codec::Run::Complete
            }
            Ok(End::Complete(data)) => {
                match self.current(&mut current, ctx) {
                    Ok(current) => {
                        input.clear(codec);
                        net::publish(
                            self.root,
                            &current,
                            [data.map(|data| Ok(Event::Data(data)))],
                            Completion::Complete,
                            None,
                            ctx,
                        );
                    }
                    Err(cause) => {
                        ctx.request(cause.close());
                        drop(data);
                        input.clear(codec);
                    }
                }
                flow.record(true, response::flow::Record::Done);
                codec::Run::Complete
            }
            Err(error) => {
                match self.failed_current(&mut current, state, ctx) {
                    Some(current) => {
                        input.clear(codec);
                        net::publish(
                            self.root,
                            &current,
                            [Some(Err(error))],
                            Completion::Complete,
                            None,
                            ctx,
                        );
                    }
                    None => {
                        drop(error);
                        input.clear(codec);
                    }
                }
                flow.record(true, response::flow::Record::Done);
                codec::Run::Close
            }
        }
    }
}
