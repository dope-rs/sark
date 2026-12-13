use crate::http::field::metadata::{
    block::{self, Connect, Initial, Kind},
    hpack::decode::{self, Admission, Failure, decoder::lookup, limit, mode, strings::Retention},
    lower::{self, Commit, Payload},
    section::{
        self, rules,
        state::{
            complete,
            decode::{Final, Indexed, Sink},
        },
        storage,
    },
    strings::Cursor,
};
use crate::http::payload::compress::dynamic::insert::stages;
use mode::{Facts, Index, Mode, Record, Route};

type Lease<P> = <<P as section::Policy>::Block as storage::Block>::Format;
type State<P, C> = <P as rules::Policy>::State<C>;

pub(super) struct Header<P: rules::Policy, C: Initial> {
    state: State<P, C>,
    writer: storage::Writer<P::Block>,
}

impl<P: rules::Policy, C: Initial> Header<P, C> {
    pub(super) fn new(writer: storage::Writer<P::Block>, kind: Kind, connect: Connect) -> Self {
        Self {
            state: <P::State<C> as complete::Sink<P, C>>::new(kind, connect, block::Version::Two),
            writer,
        }
    }

    pub(super) fn step<'a>(&'a mut self, scratch: &'a mut storage::Scratch) -> Step<'a, P, C> {
        Step {
            state: &mut self.state,
            writer: &mut self.writer,
            scratch,
        }
    }

    pub(super) fn finish(
        self,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, Failure<lower::Error>> {
        self.state
            .seal(self.writer, scratch)
            .map_err(|cause| Failure::Sink(cause.into()))
    }
}

pub(super) struct Step<'a, P: rules::Policy, C: Initial> {
    state: &'a mut State<P, C>,
    writer: &'a mut storage::Writer<P::Block>,
    scratch: &'a mut storage::Scratch,
}

type Current<P, C> = Mode<
    <State<P, C> as complete::Sink<P, C>>::Rule,
    <State<P, C> as Sink<P, C>>::Direct,
    <State<P, C> as Sink<P, C>>::Scratch,
>;

pub(super) struct Active<P: rules::Policy, C: Initial> {
    facts: Facts,
    state: Current<P, C>,
}

impl<P: rules::Policy, C: Initial> Step<'_, P, C> {
    fn string_error(cause: lower::StringError) -> decode::Failure<lower::Error> {
        match cause {
            lower::StringError::Bound(cause) => decode::Error::from(cause).into(),
            lower::StringError::Decode { cause, progress } => {
                decode::Error::encoding(cause, progress).into()
            }
            lower::StringError::Store(cause) => decode::Failure::Sink(cause),
        }
    }

    fn store<A: rules::Push, F: Commit<State<P, C>, Lease<P>>>(
        &mut self,
        field: F,
        admit: Admission,
    ) {
        match admit {
            Admission::Admitted => {
                field.commit::<A>(self.state, &mut self.writer.lease, self.scratch)
            }
            Admission::Exceeded => {
                field.cancel(&mut self.writer.lease, self.scratch);
                rules::Validate::value(self.state, block::Validation::Malformed);
            }
        }
    }

    fn cancel(&mut self, active: <Self as mode::Kind>::Active) {
        match active.state {
            Mode::Direct(value) => value.cancel(&mut self.writer.lease, self.scratch),
            Mode::Scratch(value) => value.cancel(&mut self.writer.lease, self.scratch),
            Mode::Validate | Mode::IndexOnly | Mode::Buffered(_) => {}
        }
    }

    fn skip(
        sink: &mut Self,
        budget: &mut limit::Budget,
        name_len: usize,
        value: &block::Valued<'_>,
    ) {
        rules::Validate::value(sink.state, value.validation());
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
                rules::Validate::value(sink.state, value.validation());
                complete::Sink::<P, C>::push::<A>(
                    sink.state,
                    sink.writer,
                    sink.scratch,
                    rule,
                    name.span(),
                    *value,
                    facts.index.indexing(),
                )
                .map_err(|cause| decode::Failure::Sink(cause.into()))
            }
            Admission::Exceeded => {
                rules::Validate::value(sink.state, block::Validation::Malformed);
                Ok(())
            }
        }
    }
}

impl<P: rules::Policy, C: Initial> mode::Kind for Step<'_, P, C> {
    type Active = Active<P, C>;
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
        rules::Validate::value(sink.state, value);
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
                match complete::Sink::<P, C>::select(sink.state, name) {
                    Indexed::Skip => Mode::IndexOnly,
                    Indexed::Buffered(rule) => Mode::Buffered(rule),
                }
            }
            (Index::Plain | Index::Never, Some(name)) => sink
                .state
                .begin(sink.writer, sink.scratch, name, facts.index.indexing())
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
        match complete::Sink::<P, C>::select(sink.state, name) {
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
                    rules::Validate::value(sink.state, block::Validation::Malformed);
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

impl<'a, P: rules::Policy, C: Initial, F: Payload<Lease<P>>> mode::Output<Step<'a, P, C>> for F {
    fn write(
        &mut self,
        sink: &mut Step<'a, P, C>,
        cursor: &mut Cursor,
        bytes: &[u8],
    ) -> Result<(), Failure<lower::Error>> {
        self.feed(&mut sink.writer.lease, cursor, bytes)
            .map_err(Step::<P, C>::string_error)
    }
}
