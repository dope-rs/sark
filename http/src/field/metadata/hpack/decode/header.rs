use o3::{
    buffer::pool,
    mem::{self, slot::Occupied},
};

use crate::field::metadata::{
    block::{self, Connect, Initial, Kind},
    hpack::decode::{
        self, Admission, Block, Decoder, Failure, decoder::lookup, limit, mode, phase::Phase, strings::Retention,
    },
    lower::{self, Commit, Payload},
    section::{
        rules,
        state::{
            complete,
            decode::{Final, Indexed, Sink},
        },
        storage,
    },
    strings::Cursor,
};
use crate::payload::compress::dynamic::insert::stages;
use mode::{Facts, Index, Mode, Record, Route};

type State<P, C> = <P as rules::Policy>::State<C>;

pub struct Header<P: rules::Policy, C: Initial> {
    state: State<P, C>,
    writer: storage::Writer<P::Block>,
    scratch: storage::Scratch,
}

impl<P: rules::Policy, C: Initial> Header<P, C> {
    pub fn try_new(
        lease: pool::Span,
        kind: Kind,
        connect: Connect,
        mut scratch: storage::Scratch,
    ) -> Result<Self, (storage::Scratch, lower::Error)> {
        let writer = match storage::Writer::try_new(lease) {
            Ok(writer) => writer,
            Err(cause) => return Err((scratch, lower::Error::Capacity { cause })),
        };
        scratch.clear();
        Ok(Self {
            state: <P::State<C> as complete::Sink<P, C>>::new(kind, connect, block::Version::Two),
            writer,
            scratch,
        })
    }

    pub fn into_block(self, decoder: Decoder) -> Block<P, C> {
        let budget = decoder.budget();
        Block {
            phase: Phase::new(decoder),
            budget,
            header: self,
        }
    }

    pub fn decode<A: rules::Push>(
        mut header: Occupied<'_, Self>,
        mut decoder: Decoder,
        input: &[u8],
        idle: mem::raw::Vacant<'_, impl From<(Decoder, storage::Scratch)>>,
    ) -> Result<(Final<P, C>, Admission), Failure<lower::Error>> {
        let mut budget = decoder.budget();
        decoder.dyn_table = decoder.core.decode_to::<Self, A>(
            decoder.dyn_table,
            input,
            &mut budget,
            header.get_mut(),
        )?;
        Self::finish(header, decoder, budget.admission, idle)
    }

    pub(super) fn finish(
        header: Occupied<'_, Self>,
        decoder: Decoder,
        admit: Admission,
        idle: mem::raw::Vacant<'_, impl From<(Decoder, storage::Scratch)>>,
    ) -> Result<(Final<P, C>, Admission), Failure<lower::Error>> {
        let Self {
            state,
            writer,
            mut scratch,
        } = header.into_inner();
        let head = state
            .seal(writer, &mut scratch)
            .map_err(|cause| Failure::Sink(cause.into()))?;
        idle.insert((decoder, scratch).into());
        Ok((head, admit))
    }

    pub(super) fn recycle(self) -> storage::Scratch {
        let Self {
            state,
            writer,
            mut scratch,
        } = self;
        drop(state);
        drop(writer);
        scratch.clear();
        scratch
    }
}

pub(super) struct Active<R, D, S> {
    facts: Facts,
    state: Mode<R, D, S>,
}

impl<P: rules::Policy, C: block::Initial> Header<P, C> {
    fn string_error(cause: lower::StringError) -> decode::Failure<lower::Error> {
        match cause {
            lower::StringError::Bound(cause) => decode::Error::from(cause).into(),
            lower::StringError::Decode { cause, progress } => {
                decode::Error::encoding(cause, progress).into()
            }
            lower::StringError::Store(cause) => decode::Failure::Sink(cause),
        }
    }

    fn store<A: rules::Push, F: Commit<State<P, C>>>(&mut self, field: F, admit: Admission) {
        match admit {
            Admission::Admitted => {
                field.commit::<A>(&mut self.state, &mut self.writer.lease, &mut self.scratch)
            }
            Admission::Exceeded => {
                field.cancel(&mut self.writer.lease, &mut self.scratch);
                rules::Validate::value(&mut self.state, block::Validation::Malformed);
            }
        }
    }

    fn cancel(&mut self, active: <Self as mode::Kind>::Active) {
        match active.state {
            Mode::Direct(value) => value.cancel(&mut self.writer.lease, &mut self.scratch),
            Mode::Scratch(value) => value.cancel(&mut self.writer.lease, &mut self.scratch),
            Mode::Validate | Mode::IndexOnly | Mode::Buffered(_) => {}
        }
    }

    fn skip(
        sink: &mut Self,
        budget: &mut limit::Budget,
        name_len: usize,
        value: &block::Valued<'_>,
    ) {
        rules::Validate::value(&mut sink.state, value.validation());
        budget.admit(name_len, value.span().len());
    }

    fn buffered<A: rules::Push>(
        sink: &mut Self,
        budget: &mut limit::Budget,
        facts: Facts,
        rule: <State<P, C> as complete::Sink<P, C>>::Rule,
        name: &block::Named<'_>,
        value: &block::Valued<'_>,
    ) -> Result<(), decode::Failure<lower::Error>> {
        match budget.admit(facts.len, value.span().len()) {
            Admission::Admitted => {
                rules::Validate::value(&mut sink.state, value.validation());
                complete::Sink::<P, C>::push::<A>(
                    &mut sink.state,
                    &mut sink.writer,
                    &mut sink.scratch,
                    rule,
                    name.span(),
                    *value,
                    facts.index.indexing(),
                )
                .map_err(|cause| decode::Failure::Sink(cause.into()))
            }
            Admission::Exceeded => {
                rules::Validate::value(&mut sink.state, block::Validation::Malformed);
                Ok(())
            }
        }
    }
}

impl<P: rules::Policy, C: block::Initial> mode::Kind for Header<P, C> {
    type Active = Active<
        <State<P, C> as complete::Sink<P, C>>::Rule,
        <State<P, C> as Sink<P, C>>::Direct,
        <State<P, C> as Sink<P, C>>::Scratch,
    >;
    type Direct = <State<P, C> as Sink<P, C>>::Direct;
    type Scratch = <State<P, C> as Sink<P, C>>::Scratch;
    type Check = ();
    type Error = decode::Failure<lower::Error>;

    const RETENTION: Retention = Retention::Retained;

    fn facts(active: &Self::Active) -> Facts {
        active.facts
    }

    fn route(active: &mut Self::Active) -> Route<'_, Self::Direct, Self::Scratch, ()> {
        match &mut active.state {
            Mode::Validate => Route::Validate(()),
            Mode::Buffered(_) | Mode::IndexOnly => Route::Retain,
            Mode::Direct(field) => Route::Direct(field),
            Mode::Scratch(field) => Route::Scratch(field),
        }
    }

    fn validate(sink: &mut Self, (): (), value: block::Validation) {
        rules::Validate::value(&mut sink.state, value);
    }

    fn begin(
        sink: &mut Self,
        span: Option<block::Named<'_>>,
        facts: Facts,
    ) -> Result<Self::Active, Self::Error> {
        let state = match (facts.index, span) {
            (Index::Indexed, None) => Mode::IndexOnly,
            (Index::Plain | Index::Never, None) => Mode::Validate,
            (Index::Indexed, Some(name)) => {
                match complete::Sink::<P, C>::select(&mut sink.state, name) {
                    Indexed::Skip => Mode::IndexOnly,
                    Indexed::Buffered(rule) => Mode::Buffered(rule),
                }
            }
            (Index::Plain | Index::Never, Some(name)) => sink
                .state
                .begin(
                    &mut sink.writer,
                    &mut sink.scratch,
                    name,
                    facts.index.indexing(),
                )
                .map_err(decode::Failure::Sink)?,
        };
        Ok(Active { facts, state })
    }

    fn field<A: rules::Push>(
        sink: &mut Self,
        budget: &mut limit::Budget,
        table: &stages::Ready,
        index: usize,
    ) -> Result<(), Self::Error> {
        let (name, value) = lookup::get(table, index)?;
        let facts = Facts {
            len: name.span().len(),
            index: Index::Indexed,
        };
        match complete::Sink::<P, C>::select(&mut sink.state, name) {
            Indexed::Skip => {
                Self::skip(sink, budget, facts.len, &value);
                Ok(())
            }
            Indexed::Buffered(rule) => {
                Self::buffered::<A>(sink, budget, facts, rule, &name, &value)
            }
        }
    }

    fn finish<A: rules::Push>(
        active: Self::Active,
        sink: &mut Self,
        budget: &mut limit::Budget,
        record: Record<'_>,
    ) -> Result<(), Self::Error> {
        let Active { facts, state } = active;
        match state {
            Mode::Validate | Mode::IndexOnly => match &record {
                Record::Retained(_, value) => Self::skip(sink, budget, facts.len, value),
                Record::Counted(len) => {
                    budget.admit(facts.len, *len);
                }
            },
            Mode::Buffered(rule) => match &record {
                Record::Retained(name, value) => {
                    return Self::buffered::<A>(sink, budget, facts, rule, name, value);
                }
                Record::Counted(len) => {
                    budget.exceed(facts.len, *len);
                    rules::Validate::value(&mut sink.state, block::Validation::Malformed);
                }
            },
            Mode::Direct(value) => sink.store::<A, _>(value, budget.admit(facts.len, record.len())),
            Mode::Scratch(value) => {
                sink.store::<A, _>(value, budget.admit(facts.len, record.len()))
            }
        }
        Ok(())
    }

    fn discard<T>(table: T, active: Self::Active, sink: &mut Self) {
        drop(table);
        sink.cancel(active);
    }

    fn failed<T>(
        table: T,
        active: Self::Active,
        sink: &mut Self,
        error: Self::Error,
    ) -> Self::Error {
        match &error {
            decode::Failure::Sink(_) => {
                sink.cancel(active);
                drop(table);
            }
            decode::Failure::Decode(_) => {
                Self::discard(table, active, sink);
            }
        }
        error
    }
}

impl<P: rules::Policy, C: Initial, F: Payload> mode::Output<Header<P, C>> for F {
    fn write(
        &mut self,
        sink: &mut Header<P, C>,
        cursor: &mut Cursor,
        bytes: &[u8],
    ) -> Result<(), Failure<lower::Error>> {
        self.feed(&mut sink.writer.lease, cursor, bytes)
            .map_err(Header::<P, C>::string_error)
    }
}
