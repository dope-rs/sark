use core::marker::PhantomData;

use crate::field::metadata::{
    block, lower,
    section::{rules, state::decode::Sink, storage},
    strings::Cursor,
};

use super::super::{self as decode, limit};
use super::{Facts, Field, Index, Kind, Name, NameRoute, Route, Value};

type State<P, C> = <P as rules::Policy>::State<C>;

pub(in crate::field::metadata::hpack::decode) struct Store<P, C>(PhantomData<fn() -> (P, C)>);

pub enum FieldState<R, D, S> {
    PlainSkip,
    PlainBuffered(R),
    PlainDirect(D),
    PlainScratch(S),
    IndexedSkip,
    IndexedBuffered(R),
}

pub(in crate::field::metadata::hpack::decode) struct Storage<R, D, S> {
    facts: Facts,
    state: FieldState<R, D, S>,
}

impl<P: rules::Policy, C: block::Initial> Store<P, C> {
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
        sink: &mut <Self as Kind>::Sink,
        budget: &mut limit::Budget,
        name_len: usize,
        value: block::Valued<'_>,
    ) {
        rules::Validate::value(&mut sink.0, value.validation());
        budget.admit(name_len, value.span().len());
    }

    fn buffered<A: rules::Push>(
        sink: &mut <Self as Kind>::Sink,
        budget: &mut limit::Budget,
        facts: Facts,
        rule: <State<P, C> as Sink<P, C>>::Rule,
        name: block::Named<'_>,
        value: block::Valued<'_>,
    ) -> Result<(), decode::Failure<lower::Error>> {
        match budget.admit(facts.len, value.span().len()) {
            limit::Admission::Admitted => {
                rules::Validate::value(&mut sink.0, value.validation());
                State::<P, C>::field::<A>(
                    &mut sink.0,
                    &mut sink.1,
                    &mut sink.2,
                    rule,
                    name.span(),
                    value.span(),
                    facts.index.indexing(),
                )
                .map_err(decode::Failure::Sink)
            }
            limit::Admission::Exceeded => {
                rules::Validate::value(&mut sink.0, block::Validation::Malformed);
                Ok(())
            }
        }
    }
}

impl<P: rules::Policy, C: block::Initial> Kind for Store<P, C> {
    type Sink = (State<P, C>, storage::Writer<P::Block>, storage::Scratch);
    type Active = Storage<
        <State<P, C> as Sink<P, C>>::Rule,
        <State<P, C> as Sink<P, C>>::Direct,
        <State<P, C> as Sink<P, C>>::Scratch,
    >;
    type Direct = <State<P, C> as Sink<P, C>>::Direct;
    type Scratch = <State<P, C> as Sink<P, C>>::Scratch;
    type Error = decode::Failure<lower::Error>;

    fn new() -> Self {
        Self(PhantomData)
    }
    fn name(&self) -> NameRoute {
        NameRoute::Retain
    }
    fn facts(active: &Self::Active) -> Facts {
        active.facts
    }

    fn route(active: &mut Self::Active) -> Route<'_, Self::Direct, Self::Scratch> {
        match &mut active.state {
            FieldState::PlainSkip => Route::Validate,
            FieldState::PlainBuffered(_)
            | FieldState::IndexedSkip
            | FieldState::IndexedBuffered(_) => Route::Retain,
            FieldState::PlainDirect(field) => Route::Direct(field),
            FieldState::PlainScratch(field) => Route::Scratch(field),
        }
    }

    fn validate(sink: &mut Self::Sink, value: block::Validation) {
        rules::Validate::value(&mut sink.0, value);
    }

    fn begin(sink: &mut Self::Sink, name: Name<'_>) -> Result<Self::Active, Self::Error> {
        let Name { span, facts } = name;
        let state = match (facts.index, span) {
            (Index::Indexed, None) => FieldState::IndexedSkip,
            (Index::Plain | Index::Never, None) => FieldState::PlainSkip,
            (Index::Indexed, Some(name)) => sink.0.indexed(name),
            (Index::Plain | Index::Never, Some(name)) => sink
                .0
                .begin(&mut sink.1, &mut sink.2, name, facts.index.indexing())
                .map_err(decode::Failure::Sink)?,
        };
        Ok(Storage { facts, state })
    }

    fn field<A: rules::Push>(
        sink: &mut Self::Sink,
        budget: &mut limit::Budget,
        name: block::Named<'_>,
        value: block::Valued<'_>,
    ) -> Result<(), Self::Error> {
        let facts = Facts {
            len: name.span().len(),
            index: Index::Indexed,
        };
        let state = sink.0.indexed(name);
        Self::finish::<A>(
            Storage { facts, state },
            sink,
            budget,
            Field {
                name,
                value: Value::Retained(value),
            },
        )
    }

    fn finish<A: rules::Push>(
        active: Self::Active,
        sink: &mut Self::Sink,
        budget: &mut limit::Budget,
        field: Field<'_>,
    ) -> Result<(), Self::Error> {
        let Storage { facts, state } = active;
        match state {
            FieldState::PlainSkip | FieldState::IndexedSkip => match field.value {
                Value::Retained(value) => Self::skip(sink, budget, facts.len, value),
                Value::Counted(len) => {
                    budget.admit(facts.len, len);
                }
            },
            FieldState::PlainBuffered(rule) | FieldState::IndexedBuffered(rule) => {
                match field.value {
                    Value::Retained(value) => {
                        return Self::buffered::<A>(sink, budget, facts, rule, field.name, value);
                    }
                    Value::Counted(len) => {
                        budget.exceed(facts.len, len);
                        rules::Validate::value(&mut sink.0, block::Validation::Malformed);
                    }
                }
            }
            FieldState::PlainDirect(value) => match budget.admit(facts.len, field.value.len()) {
                limit::Admission::Admitted => {
                    sink.0.finish_direct::<A>(value, &mut sink.1, &mut sink.2)
                }
                limit::Admission::Exceeded => {
                    State::<P, C>::rollback_direct(value, &mut sink.1);
                    rules::Validate::value(&mut sink.0, block::Validation::Malformed);
                }
            },
            FieldState::PlainScratch(value) => match budget.admit(facts.len, field.value.len()) {
                limit::Admission::Admitted => {
                    sink.0.finish_scratch::<A>(value, &mut sink.1, &mut sink.2)
                }
                limit::Admission::Exceeded => {
                    State::<P, C>::rollback_scratch(value, &mut sink.2);
                    rules::Validate::value(&mut sink.0, block::Validation::Malformed);
                }
            },
        }
        Ok(())
    }

    fn string(
        field: &mut Self::Direct,
        sink: &mut Self::Sink,
        string: &mut Cursor,
        input: &[u8],
    ) -> Result<(), Self::Error> {
        State::<P, C>::string(field, &mut sink.1, string, input).map_err(Self::string_error)
    }

    fn scratch_string(
        field: &mut Self::Scratch,
        string: &mut Cursor,
        input: &[u8],
    ) -> Result<(), Self::Error> {
        State::<P, C>::scratch_string(field, string, input).map_err(Self::string_error)
    }

    fn rollback(active: Self::Active, sink: &mut Self::Sink) {
        match active.state {
            FieldState::PlainDirect(value) => State::<P, C>::rollback_direct(value, &mut sink.1),
            FieldState::PlainScratch(value) => State::<P, C>::rollback_scratch(value, &mut sink.2),
            FieldState::PlainSkip
            | FieldState::IndexedSkip
            | FieldState::PlainBuffered(_)
            | FieldState::IndexedBuffered(_) => {}
        }
    }
    fn failed<T>(
        table: T,
        active: Self::Active,
        sink: &mut Self::Sink,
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
