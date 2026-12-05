use o3::{buffer::pool, mem};

use crate::field::metadata::{
    block::{self, Connect, Initial, Kind},
    hpack::decode::{
        self, Admission, Block, Decoder, Failure, limit, mode, phase::Phase, strings::Retention,
    },
    lower,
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
            state: <P::State<C> as Sink<P, C>>::h2(kind, connect),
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

    pub fn decode<A: rules::Push, E: From<Failure<lower::Error>>>(
        mut self,
        decoder: Decoder,
        input: &[u8],
        idle: mem::raw::Vacant<'_, impl From<(Decoder, storage::Scratch)>>,
    ) -> Result<(Final<P, C>, Admission), E> {
        let mut budget = decoder.budget();
        let decoder = match decoder.decode_to::<Self, A>(input, &mut budget, &mut self) {
            Ok(decoder) => decoder,
            Err(cause) => {
                drop(self);
                return Err(cause.into());
            }
        };
        self.finish(decoder, budget.admission, idle)
    }

    pub(super) fn finish<E: From<Failure<lower::Error>>>(
        self,
        decoder: Decoder,
        admit: Admission,
        idle: mem::raw::Vacant<'_, impl From<(Decoder, storage::Scratch)>>,
    ) -> Result<(Final<P, C>, Admission), E> {
        let Self {
            state,
            writer,
            mut scratch,
        } = self;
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

    fn skip(
        sink: &mut Self,
        budget: &mut limit::Budget,
        name_len: usize,
        value: block::Valued<'_>,
    ) {
        rules::Validate::value(&mut sink.state, value.validation());
        budget.admit(name_len, value.span().len());
    }

    fn buffered<A: rules::Push>(
        sink: &mut Self,
        budget: &mut limit::Budget,
        facts: Facts,
        rule: <State<P, C> as complete::Sink<P, C>>::Rule,
        name: block::Named<'_>,
        value: block::Valued<'_>,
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
                    value.span(),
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
    type Error = decode::Failure<lower::Error>;

    const NAMES: Retention = Retention::Retained;

    fn facts(active: &Self::Active) -> Facts {
        active.facts
    }

    fn route(active: &mut Self::Active) -> Route<'_, Self::Direct, Self::Scratch> {
        match &mut active.state {
            Mode::Validate => Route::Validate,
            Mode::Buffered(_) | Mode::IndexOnly => Route::Retain,
            Mode::Direct(field) => Route::Direct(field),
            Mode::Scratch(field) => Route::Scratch(field),
        }
    }

    fn validate(sink: &mut Self, value: block::Validation) {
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
        name: block::Named<'_>,
        value: block::Valued<'_>,
    ) -> Result<(), Self::Error> {
        let facts = Facts {
            len: name.span().len(),
            index: Index::Indexed,
        };
        match complete::Sink::<P, C>::select(&mut sink.state, name) {
            Indexed::Skip => {
                Self::skip(sink, budget, facts.len, value);
                Ok(())
            }
            Indexed::Buffered(rule) => Self::buffered::<A>(sink, budget, facts, rule, name, value),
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
            Mode::Validate | Mode::IndexOnly => match record {
                Record::Retained(_, value) => Self::skip(sink, budget, facts.len, value),
                Record::Counted(len) => {
                    budget.admit(facts.len, len);
                }
            },
            Mode::Buffered(rule) => match record {
                Record::Retained(name, value) => {
                    return Self::buffered::<A>(sink, budget, facts, rule, name, value);
                }
                Record::Counted(len) => {
                    budget.exceed(facts.len, len);
                    rules::Validate::value(&mut sink.state, block::Validation::Malformed);
                }
            },
            Mode::Direct(value) => match budget.admit(facts.len, record.len()) {
                Admission::Admitted => {
                    sink.state
                        .finish_direct::<A>(value, &mut sink.writer, &mut sink.scratch)
                }
                Admission::Exceeded => {
                    State::<P, C>::rollback_direct(value, &mut sink.writer);
                    rules::Validate::value(&mut sink.state, block::Validation::Malformed);
                }
            },
            Mode::Scratch(value) => match budget.admit(facts.len, record.len()) {
                Admission::Admitted => {
                    sink.state
                        .finish_scratch::<A>(value, &mut sink.writer, &mut sink.scratch)
                }
                Admission::Exceeded => {
                    State::<P, C>::rollback_scratch(value, &mut sink.scratch);
                    rules::Validate::value(&mut sink.state, block::Validation::Malformed);
                }
            },
        }
        Ok(())
    }

    fn string(
        field: &mut Self::Direct,
        sink: &mut Self,
        string: &mut Cursor,
        input: &[u8],
    ) -> Result<(), Self::Error> {
        State::<P, C>::string(field, &mut sink.writer, string, input).map_err(Self::string_error)
    }

    fn scratch_string(
        field: &mut Self::Scratch,
        string: &mut Cursor,
        input: &[u8],
    ) -> Result<(), Self::Error> {
        State::<P, C>::scratch_string(field, string, input).map_err(Self::string_error)
    }

    fn rollback(active: Self::Active, sink: &mut Self) {
        match active.state {
            Mode::Direct(value) => State::<P, C>::rollback_direct(value, &mut sink.writer),
            Mode::Scratch(value) => State::<P, C>::rollback_scratch(value, &mut sink.scratch),
            Mode::Validate | Mode::IndexOnly | Mode::Buffered(_) => {}
        }
    }
    fn failed<T>(
        table: T,
        active: Self::Active,
        sink: &mut Self,
        error: Self::Error,
    ) -> Self::Error {
        match &error {
            decode::Failure::Sink(_) => {
                Self::rollback(active, sink);
                drop(table);
            }
            decode::Failure::Decode(_) => {
                drop(table);
                Self::rollback(active, sink);
            }
        }
        error
    }
}
