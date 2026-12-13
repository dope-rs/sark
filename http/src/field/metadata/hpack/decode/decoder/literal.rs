use std::num::NonZero;

use crate::{
    field::metadata::{block, section::rules::Push},
    payload::compress::{
        dynamic,
        dynamic::insert::{self, stages},
    },
};

use crate::field::metadata::hpack::{
    decode::{
        self, Admission,
        decoder::{Core, lookup},
        limit, mode,
        phase::Phase,
        strings,
    },
    statics,
};

type Value = insert::Draft<block::Value>;

pub(in crate::field::metadata::hpack::decode) enum Path {
    Ready(stages::Ready),
    Staged(Value),
}

pub(crate) struct Literal {
    pub(in crate::field::metadata::hpack::decode) limit: limit::Limit,
    pub(in crate::field::metadata::hpack::decode) index: mode::Index,
}

pub(crate) struct Named<T> {
    limit: limit::Limit,
    pub(in crate::field::metadata::hpack::decode) mode: T,
    pub(in crate::field::metadata::hpack::decode) name: strings::Retention,
}

impl Literal {
    pub(in crate::field::metadata::hpack::decode) fn new(
        table: &stages::Ready,
        budget: &limit::Budget,
        index: mode::Index,
    ) -> Self {
        let limit = budget.retention();
        let limit = match index {
            mode::Index::Plain | mode::Index::Never => limit,
            mode::Index::Indexed => match table.max_size().checked_sub(dynamic::ENTRY_OVERHEAD) {
                Some(capacity) => limit.max(capacity),
                None => limit,
            },
        };
        Self { limit, index }
    }

    pub(in crate::field::metadata::hpack::decode) fn begin<M: mode::Kind>(
        self,
        sink: &mut M,
        span: Option<block::Named<'_>>,
        len: usize,
    ) -> Result<Named<M::Active>, M::Error> {
        let name = match span {
            Some(_) => strings::Retention::Retained,
            None => strings::Retention::Counted,
        };
        let facts = mode::Facts {
            len,
            index: self.index,
        };
        let mode = M::begin(sink, span, facts)?;
        Ok(Named {
            limit: self.limit,
            mode,
            name,
        })
    }

    pub(in crate::field::metadata::hpack::decode) fn retention<M: mode::Kind>(
        &self,
    ) -> limit::Limit {
        match M::RETENTION {
            strings::Retention::Retained => self.limit,
            strings::Retention::Counted => limit::Limit::new(Some(0)),
        }
    }

    fn referenced<M: mode::Kind>(
        self,
        core: &mut Core,
        table: &stages::Ready,
        index: NonZero<usize>,
        sink: &mut M,
    ) -> Result<Named<M::Active>, M::Error> {
        let (name, _) = lookup::get(table, index.get())?;
        let len = name.span().len();
        let scratch = &mut core.name_scratch;
        let span = match self.retention::<M>().admit(len) {
            Admission::Admitted => {
                scratch.copy_from(name).map_err(decode::Error::Allocation)?;
                Some(block::Named::from(&*scratch))
            }
            Admission::Exceeded => None,
        };
        self.begin(sink, span, len)
    }

    fn staged<M: mode::Kind>(
        self,
        table: &Value,
        sink: &mut M,
    ) -> Result<Named<M::Active>, M::Error> {
        let name = table.named();
        self.begin(sink, Some(name), name.span().len())
    }

    pub(in crate::field::metadata::hpack::decode) fn indexed<M: mode::Kind>(
        self,
        core: &mut Core,
        table: stages::Ready,
        index: NonZero<usize>,
        sink: &mut M,
    ) -> Result<(Path, Named<M::Active>), M::Error> {
        let path = match table.begin() {
            stages::Begin::Name(table) => copy_name(table, index)?,
            stages::Begin::Omitted(table) => Path::Ready(table),
        };
        let next = match &path {
            Path::Staged(table) => self.staged(table, sink)?,
            Path::Ready(table) => self.referenced(core, table, index, sink)?,
        };
        Ok((path, next))
    }

    pub(in crate::field::metadata::hpack::decode) fn saved<M: mode::Kind>(
        self,
        core: &Core,
        len: usize,
        retain: strings::Retention,
        sink: &mut M,
    ) -> Result<Named<M::Active>, M::Error> {
        let span = match retain {
            strings::Retention::Retained => Some(block::Named::from(&core.name_scratch)),
            strings::Retention::Counted => None,
        };
        self.begin(sink, span, len)
    }
}

impl<T> Named<T> {
    pub(in crate::field::metadata::hpack::decode) fn limit<M: mode::Kind<Active = T>>(
        &self,
    ) -> limit::Limit {
        self.limit.after(M::facts(&self.mode).len)
    }

    pub(in crate::field::metadata::hpack::decode) fn route<M: mode::Kind<Active = T>>(
        &mut self,
    ) -> mode::Route<'_, M::Direct, M::Scratch, M::Check> {
        M::route(&mut self.mode)
    }

    pub(in crate::field::metadata::hpack::decode) fn index<M: mode::Kind<Active = T>>(
        &self,
    ) -> mode::Index {
        M::facts(&self.mode).index
    }
}

fn copy_name(
    table: insert::Draft<block::Scan>,
    index: NonZero<usize>,
) -> Result<Path, decode::Error> {
    let index = index.get();
    let copied = if index < statics::FIRST_DYNAMIC {
        let Some(field) = statics::TABLE.get(index) else {
            return Err(decode::Error::BadIndex);
        };
        table.set_name(field.name())
    } else {
        table.copy(index - statics::FIRST_DYNAMIC)
    };
    match copied {
        Ok(table) => Ok(Path::Staged(table)),
        Err(rejected) => {
            let (table, error) = rejected.into_parts();
            match error {
                insert::Error::Capacity { .. } => Ok(Path::Ready(table.discard())),
                insert::Error::Index { .. } => Err(decode::Error::BadIndex),
                error => Err(decode::Error::from(error)),
            }
        }
    }
}

pub(in crate::field::metadata::hpack::decode) fn start<M: mode::Kind>(
    core: &mut Core,
    table: stages::Ready,
    budget: &limit::Budget,
    index: usize,
    kind: mode::Index,
    sink: &mut M,
) -> Result<Phase<M::Active>, M::Error> {
    let context = Literal::new(&table, budget, kind);
    let Some(index) = NonZero::new(index) else {
        return Ok(match kind {
            mode::Index::Plain | mode::Index::Never => Phase::ReadyNamePrefix(table, context),
            mode::Index::Indexed => match table.begin() {
                stages::Begin::Name(decoder) => Phase::StagedNamePrefix(decoder, context),
                stages::Begin::Omitted(decoder) => Phase::ReadyNamePrefix(decoder, context),
            },
        });
    };
    match kind {
        mode::Index::Plain | mode::Index::Never => {
            let next = context.referenced(core, &table, index, sink)?;
            Ok(Phase::ReadyValuePrefix(table, next))
        }
        mode::Index::Indexed => {
            let (path, context) = context.indexed(core, table, index, sink)?;
            Ok(match path {
                Path::Ready(decoder) => Phase::ReadyValuePrefix(decoder, context),
                Path::Staged(decoder) => Phase::StagedValuePrefix(decoder, context),
            })
        }
    }
}

pub(in crate::field::metadata::hpack::decode) fn value<M: mode::Kind, A: Push>(
    core: &Core,
    mut table: stages::Ready,
    budget: &mut limit::Budget,
    context: Named<M::Active>,
    len: usize,
    retain: strings::Retention,
    sink: &mut M,
) -> Result<stages::Ready, M::Error> {
    match context.index::<M>() {
        mode::Index::Plain | mode::Index::Never => {}
        mode::Index::Indexed => {
            table.edit().reject();
        }
    }
    let record = match (context.name, retain) {
        (strings::Retention::Retained, strings::Retention::Retained) => mode::Record::Retained(
            block::Named::from(&core.name_scratch),
            block::Valued::from(&core.value_scratch),
        ),
        _ => mode::Record::Counted(len),
    };
    M::finish::<A>(context.mode, sink, budget, record)?;
    Ok(table)
}

pub(in crate::field::metadata::hpack::decode) fn staged_name<M: mode::Kind>(
    table: insert::Draft<block::Scan>,
    context: Literal,
    sink: &mut M,
) -> Result<(Value, Named<M::Active>), M::Error> {
    let decoder = table
        .finish()
        .map_err(|rejected| decode::Error::from(rejected.discard()))?;
    let context = context.staged(&decoder, sink)?;
    Ok((decoder, context))
}

pub(in crate::field::metadata::hpack::decode) fn staged_value<M: mode::Kind, A: Push>(
    table: Value,
    budget: &mut limit::Budget,
    context: Named<M::Active>,
    sink: &mut M,
) -> Result<stages::Ready, M::Error> {
    let name = table.named();
    let value = table.valued();
    M::finish::<A>(
        context.mode,
        sink,
        budget,
        mode::Record::Retained(name, value),
    )?;
    Ok(stages::Ready::new(table.commit()))
}

const _: () = assert!(core::mem::size_of::<usize>() >= core::mem::size_of::<u64>());
