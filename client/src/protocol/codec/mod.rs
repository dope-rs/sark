use std::{
    mem::{self, MaybeUninit},
    num::NonZero,
};

use dope::{
    core::io::transfer,
    manifold::client::session::codec::{self, staging::Buffered, storage::Edit},
};
use o3::buffer::{
    self, hold, resident, resident::staging, segments, storage, write::consume::scope,
};
use sark_http::{
    h1::{
        framing,
        head::{self, response},
        switch,
    },
    payload::response::{Method, status::Code},
};

use crate::protocol::{
    Error,
    response::{Data, Event, Fields, Head},
};
use chunks::{Chunks, Next};
use output::Completion;
use state::{Content, Framing, State};

pub(crate) mod chunks;
mod limits;
pub mod output;
mod pending;
mod retain;
pub(crate) mod state;

pub use limits::Limits;

#[derive(Clone, Copy)]
pub struct Codec {
    limits: Limits,
}

pub struct Storage<S> {
    pub(crate) source: S,
    pub(crate) head: Option<response::raw::State>,
}

impl Default for Codec {
    fn default() -> Self {
        Self::new(Limits::DEFAULT)
    }
}

impl Codec {
    pub const fn new(limits: Limits) -> Self {
        Self { limits }
    }

    pub const fn limits(&self) -> Limits {
        self.limits
    }

    pub const fn output_bound(&self) -> output::Bound {
        output::Bound::new(self.limits.body_bytes())
    }

    pub(crate) fn read_head<'a, 'd, R>(
        &self,
        storage: &'a mut Storage<R>,
        budget: &resident::Budget<'d>,
    ) -> Result<
        Option<(
            Consumed<'a, R>,
            response::Parts,
            Fields<storage::Shared<resident::State<'d>>>,
        )>,
        Error,
    >
    where
        R: hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let Some(head) = storage.head.take() else {
            return if storage.source.as_ref().is_empty() {
                Ok(None)
            } else {
                Err(Error::UnsolicitedResponse)
            };
        };
        // SAFETY: storage retains the scanned prefix and resets the scanner before destructive edits.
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
        let consumed = buffer::raw::Input::from(&mut storage.source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
            .map_err(Error::Input)?;
        let span = parts.fields();
        let view = consumed
            .view()
            .try_get(span.start()..span.end())
            .map_err(Error::Range)?;
        let mut fields = MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
        if retain::RESPONSE.can_share(view.len(), &view) {
            R::try_retain(view, budget, &mut fields)
        } else {
            R::try_copy(view, budget, &mut fields)
        }
        .map_err(Error::Retention)?;
        // SAFETY: successful Retain initialized this place exactly once.
        let fields = unsafe { fields.assume_init() };
        Ok(Some((consumed, parts, Fields::admit(fields))))
    }

    pub(crate) fn admit_head<'d>(
        &self,
        state: &mut State<'d>,
        parts: response::Parts,
        fields: Fields<storage::Shared<resident::State<'d>>>,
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
            framing::ResponseBody::None | framing::ResponseBody::Empty(_) => response::Coding::None,
            _ => admitted.coding(),
        };
        let done = match admitted.body() {
            framing::ResponseBody::None
            | framing::ResponseBody::Fixed(0)
            | framing::ResponseBody::Empty(framing::Empty::Fixed) => Completion::Complete,
            framing::ResponseBody::Fixed(len) if len > self.limits.body_bytes() => {
                return Err(Error::BodyLimit);
            }
            framing::ResponseBody::Fixed(len) => {
                state.framing = Framing::Sized {
                    left: NonZero::<usize>::MIN.saturating_add(len - 1),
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
            done,
            Some(admitted.control()),
        ))
    }

    pub(crate) fn sized<'a, 'd, R>(
        &self,
        state: &mut State<'d>,
        source: &'a mut R,
        budget: &resident::Budget<'d>,
        left: NonZero<usize>,
    ) -> Result<Option<(Consumed<'a, R>, Data<'d>, Completion)>, Error>
    where
        R: hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        state.framing = Framing::Sized { left };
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
            Some(left) => Framing::Sized { left },
            None => Framing::Head,
        };
        let done = if rest.is_none() {
            Completion::Complete
        } else {
            Completion::Pending
        };
        Ok(Some((consumed, Data::from_owner(data), done)))
    }

    pub(crate) fn until_eof<'a, 'd, R>(
        &self,
        state: &mut State<'d>,
        source: &'a mut R,
        budget: &resident::Budget<'d>,
        received: usize,
        content: Content,
    ) -> Result<Option<(Consumed<'a, R>, Data<'d>)>, Error>
    where
        R: hold::raw::Retain<'d> + buffer::raw::Consume,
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

    pub(crate) fn end<'d, R>(
        &self,
        storage: &Storage<R>,
        state: &mut State<'d>,
        budget: &resident::Budget<'d>,
    ) -> Result<End<'d>, Error>
    where
        R: hold::raw::Retain<'d>,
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
            let view = buffer::View::new(&storage.source);
            let mut owner = MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
            if retain::RESPONSE.can_share(view.len(), &view) {
                R::try_retain(view, budget, &mut owner)
            } else {
                R::try_copy(view, budget, &mut owner)
            }
            .map_err(Error::Retention)?;
            // SAFETY: successful Retain initialized this place exactly once.
            let owner = unsafe { owner.assume_init() };
            Some(Data::from_owner(owner))
        };
        state.framing = Framing::Head;
        Ok(End::Complete(data))
    }

    pub fn complete<'a, 'd>(
        &self,
        method: Method,
        source: storage::Shared,
        budget: resident::Budget<'d>,
        pool: &'a segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<crate::reply::Scoped<'a, 'd>, crate::Error> {
        let mut state = State::new(budget);
        let mut storage = Storage { source, head: None };
        let mut body = loop {
            if storage.head.is_none() && !storage.source.as_ref().is_empty() {
                storage.head = Some(response::raw::State::new(method, self.limits.head()));
            }
            let Some((consumed, parts, fields)) = self
                .read_head(&mut storage, &budget)
                .map_err(crate::Error::Protocol)?
            else {
                self.end(&storage, &mut state, &budget)
                    .map_err(crate::Error::Protocol)?;
                storage.head = None;
                storage.source.clear();
                return Err(crate::reply::Scoped::missing_head());
            };
            let admitted = self.admit_head(&mut state, parts, fields);
            consumed.commit();
            let (event, _, _) = admitted.map_err(crate::Error::Protocol)?;
            if let Some(body) = crate::reply::Scoped::try_head(pool, event)? {
                break body;
            }
        };

        loop {
            match mem::replace(&mut state.framing, Framing::Head) {
                Framing::Head => {
                    if storage.head.is_none() && !storage.source.as_ref().is_empty() {
                        storage.head = Some(response::raw::State::new(method, self.limits.head()));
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
                Framing::Sized { left } => {
                    if let Some((consumed, data, _)) = self
                        .sized(&mut state, &mut storage.source, &budget, left)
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
                        Next::Wait => {}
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
            return Ok(body);
        }
    }
}

impl<S: buffer::raw::Source> Storage<S> {
    pub fn source(&self) -> &S {
        &self.source
    }
}

impl codec::Codec for Codec {
    type Staging = Buffered;
    type State<'d> = State<'d>;
    type Storage<S> = Storage<S>;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(
            output::DATA_LIMIT,
            self.limits.head_bytes().max(output::DATA_LIMIT),
        )
    }

    fn input<'d, S>(&self, source: S, budget: resident::Budget<'d>) -> (Storage<S>, State<'d>) {
        let state = State::new(budget);
        (Storage { source, head: None }, state)
    }

    fn restart<'a, 'd, S>(&self, storage: &'a mut Storage<S>, _: &State<'d>) -> Edit<'a, S> {
        storage.head = None;
        Self::edit(storage)
    }

    fn source<S: buffer::raw::Source>(storage: &Storage<S>) -> &S {
        &storage.source
    }

    fn edit<S>(storage: &mut Storage<S>) -> Edit<'_, S> {
        Edit::new(&mut storage.source)
    }
}

type Consumed<'a, R> = buffer::raw::Input<&'a mut R, scope::Prefix<{ transfer::MAX_BYTES as u32 }>>;

pub(crate) enum End<'d> {
    Empty,
    Complete(Option<Data<'d>>),
}

fn retain_prefix<'a, 'd, R: hold::raw::Retain<'d> + buffer::raw::Consume>(
    source: &'a mut R,
    budget: &resident::Budget<'d>,
    take: NonZero<usize>,
) -> Result<(storage::Shared<resident::State<'d>>, Consumed<'a, R>), Error> {
    let consumed = buffer::raw::Input::from(source)
        .try_prefix(0, take)
        .map_err(Error::Input)?;
    let view = consumed.view();
    let mut data = MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
    if retain::RESPONSE.can_share(view.len(), &view) {
        R::try_retain(view, budget, &mut data)
    } else {
        R::try_copy(view, budget, &mut data)
    }
    .map_err(Error::Retention)?;
    // SAFETY: successful Retain initialized this place exactly once.
    let data = unsafe { data.assume_init() };
    Ok((data, consumed))
}
