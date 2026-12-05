use std::task::Poll;

use o3::buffer::{resident, storage};

use crate::{
    Nesting,
    segment::{
        Admitted, Cursor, Decode, Decoder, End,
        input::{Input, Split},
    },
};

/// Cooperative materialization of a JSON array whose elements are generated
/// JSON objects.
pub struct Nested<'d, T: Decode<C>, C: Copy = ()> {
    pub(in crate::segment) input: Input<'d>,
    pub(in crate::segment) cursor: Cursor,
    pub(in crate::segment) state: State<'d, T, C>,
    pub(in crate::segment) context: C,
    pub(in crate::segment) values: Vec<T>,
    pub(in crate::segment) error: Option<Result<(), crate::parsing::Error<'d>>>,
}

pub(in crate::segment) enum State<'d, T: Decode<C>, C: Copy> {
    Leading,
    Element { end: End },
    Group { start: usize, nesting: Nesting },
    Projecting(Split<'d>),
    Starting(Admitted<'d>),
    Decoding(Box<Decoder<'d, T, C>>),
    Delimiter,
    Trailing,
    Release,
}

impl<'d, T: Decode> Nested<'d, T> {
    pub(crate) fn try_json(input: storage::Shared) -> crate::Result<Self> {
        Ok(Self::with_input(Input::try_json(input)?, ()))
    }

    pub fn new<I, O>(input: I) -> crate::Result<Self>
    where
        I: IntoIterator<Item = O>,
        I::IntoIter: ExactSizeIterator,
        storage::Shared<resident::State<'d>>: From<O>,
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
            state: State::Leading,
            values: Vec::new(),
            context,
            error: None,
        }
    }
}
