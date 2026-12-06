mod sink;
pub(in crate::field::metadata) use sink::Sink;

use crate::field::{
    self,
    metadata::{
        block, section,
        section::{rules, storage},
    },
};

pub enum Indexed<R> {
    Skip,
    Buffered(R),
}

/// Keeps the sealed field block and the result of the policy that selected it together.
pub struct Head<P: section::Policy, C = block::Plan, S = <P as section::Policy>::Selection> {
    fields: P::Block,
    pick: S,
    control: C,
}

impl<P: section::Policy, C, S> Head<P, C, S> {
    pub fn split(self) -> (Head<P, C, ()>, S) {
        (
            Head {
                fields: self.fields,
                pick: (),
                control: self.control,
            },
            self.pick,
        )
    }

    pub fn fields(&self) -> &P::Block {
        &self.fields
    }

    pub fn control(&self) -> &C {
        &self.control
    }

    pub fn selection(&self) -> &S {
        &self.pick
    }

    pub fn into_parts(self) -> (P::Block, S, C) {
        (self.fields, self.pick, self.control)
    }

    pub fn drop_control(self) -> Head<P, (), S> {
        self.bind(())
    }

    fn bind<T>(self, control: T) -> Head<P, T, S> {
        Head {
            fields: self.fields,
            pick: self.pick,
            control,
        }
    }
}

/// The built-in policy admits every field before retaining this immutable owner;
/// a request plan exists only after both final verdicts are valid.
impl<const PREFIX: usize, S: rules::RawSelection> field::Source
    for Head<rules::RetainRaw<PREFIX, S>>
{
    fn emit<'field, Out: field::Sink<'field>>(
        &'field self,
        mut sink: Out,
    ) -> Result<Out, Out::Error> {
        for field in self.fields.iter() {
            sink = sink.entry(field::Entry::from_record(field))?;
        }
        Ok(sink)
    }
}

pub enum Final<P: section::Policy, C = block::Plan> {
    Initial(Head<P, C>, block::Framing),
    /// Admitted trailers or a push promise, without a request routing plan.
    Other(Head<P, ()>, block::Framing),
    Rejected(Rejected<P>),
}

pub struct Rejected<P: section::Policy> {
    _head: Head<P, ()>,
    sealed: block::Validation,
    finished: block::Validation,
}

impl<P: section::Policy> Rejected<P> {
    pub fn validation(&self) -> (block::Validation, block::Validation) {
        (self.sealed, self.finished)
    }
}

impl<P: section::Policy, C> Final<P, C> {
    pub(super) fn new(
        storage: storage::Finished<P::Block>,
        pick: P::Selection,
        sealed: block::Validation,
        outcome: block::Outcome<C>,
        framing: block::Framing,
    ) -> Self {
        let head = Head::<P, ()> {
            fields: <P::Block as storage::Block>::from(storage),
            pick,
            control: (),
        };
        match (sealed, outcome) {
            (block::Validation::Valid, block::Outcome::Initial(control)) => {
                Self::Initial(head.bind(control), framing)
            }
            (block::Validation::Valid, block::Outcome::Other) => Self::Other(head, framing),
            (sealed, outcome) => Self::Rejected(Rejected {
                _head: head,
                sealed,
                finished: outcome.validation(),
            }),
        }
    }

    pub fn framing(&self) -> Option<block::Framing> {
        match self {
            Self::Initial(_, framing) | Self::Other(_, framing) => Some(*framing),
            Self::Rejected(_) => None,
        }
    }
}
