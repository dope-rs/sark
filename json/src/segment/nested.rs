use std::task::Poll;

use o3::buffer::{resident, storage};

use crate::{
    Nesting,
    segment::{
        self, Admitted, Cursor, Decode, Sequence,
        input::{Input, Split},
    },
};

/// Cooperative materialization of a JSON array whose elements are generated
/// JSON objects.
pub struct Nested<'d, T: Decode<C>, C: Copy = ()> {
    pub(in crate::segment) input: Input<'d>,
    pub(in crate::segment) cursor: Cursor,
    pub(in crate::segment) state: State<'d, T, C>,
    pub(in crate::segment) spare: Option<segment::raw::Spare<'d, T::State<'d>, T::Fields>>,
    pub(in crate::segment) context: C,
    pub(in crate::segment) values: Vec<T>,
    pub(in crate::segment) error: Option<Result<(), crate::parsing::Error<'d>>>,
}

pub(in crate::segment) enum State<'d, T: Decode<C>, C: Copy> {
    Array(Sequence),
    Object {
        row: Row<'d>,
        table: segment::raw::Selection<T::Fields>,
    },
    Invalid(Nesting),
    Decoding(Box<segment::raw::Phase<'d, T::State<'d>, (), T::Fields>>),
}

pub(in crate::segment) struct Row<'d> {
    pub(in crate::segment) scan: Option<(Cursor, segment::State<'d>)>,
    pub(in crate::segment) parts: Option<Split<'d>>,
}

impl<'d, T: Decode> Nested<'d, T> {
    pub(crate) fn try_json(input: storage::Shared) -> crate::Result<Self> {
        Ok(Self::with_input(Input::try_json(input)?, ()))
    }

    pub fn new<I>(input: I) -> crate::Result<Self>
    where
        I: IntoIterator<IntoIter: ExactSizeIterator>,
        storage::Shared<resident::State<'d>>: From<I::Item>,
    {
        Ok(Self::with_input(Input::new(input)?, ()))
    }
}

impl<'d, T: Decode<C>, C: Copy> Nested<'d, T, C> {
    /// Retires completed nested values within the caller's work budget.
    pub fn retire(values: &mut Vec<T>, budget: &mut usize) -> Poll<()> {
        while let Some(value) = values.last_mut() {
            if *budget == 0 || <T as Decode<C>>::release(value, budget).is_pending() || *budget == 0
            {
                return Poll::Pending;
            }
            values.truncate(values.len() - 1);
            *budget -= 1;
        }
        Poll::Ready(())
    }

    pub fn admitted(input: Admitted<'d>, context: C) -> Self {
        Self::with_input(input.input, context)
    }

    fn with_input(input: Input<'d>, context: C) -> Self {
        Self {
            input,
            cursor: Cursor::new(),
            state: State::Array(Sequence::Leading),
            spare: None,
            values: Vec::new(),
            context,
            error: None,
        }
    }
}
