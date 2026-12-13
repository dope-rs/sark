use o3::buffer::storage::Shared;
use std::{num::NonZero, ops::ControlFlow, task::Poll};

use crate::common::{
    decode,
    schema::{RawSequence, Sequence},
};

use sark_json::{
    Raw, parsing,
    segment::{
        self, Decode, Document, Field, Order, Project, Projection, Ready, Schema, frames::Frames,
    },
};

pub struct Compound;

pub struct Number<const N: usize = 1> {
    pub value: u64,
}

pub trait DecoderExt<'d, T> {
    fn drive(
        &mut self,
        budget: NonZero<usize>,
        limit: usize,
    ) -> Result<(usize, T), parsing::Error<'d>>;

    fn finish(&mut self, budget: NonZero<usize>) -> Result<T, parsing::Error<'d>> {
        self.drive(budget, usize::MAX).map(|(_, value)| value)
    }
}

impl<'d, T: Decode> DecoderExt<'d, T> for segment::Decoder<'d, T> {
    fn drive(
        &mut self,
        budget: NonZero<usize>,
        limit: usize,
    ) -> Result<(usize, T), parsing::Error<'d>> {
        let mut turns = 0;
        loop {
            assert!(turns < limit, "decoder exceeded its turn limit");
            turns += 1;
            if let Poll::Ready(result) = self.poll(budget, ControlFlow::Break(())) {
                let ControlFlow::Break(((), value)) = result?;
                return Ok((turns, value));
            }
        }
    }
}

/// Supplies input beyond its reported reservation hint.
pub struct Short<I>(pub I);

impl<I: Iterator> Iterator for Short<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(0))
    }
}

impl<I: Iterator> ExactSizeIterator for Short<I> {}

pub struct RawField<const SEGMENTED: bool = false>(pub Raw<Shared>);

impl<const SEGMENTED: bool> Decode for RawField<SEGMENTED> {
    type State<'d> = Ready<'d, Self, Self::Fields>;
    type Fields = segment::Fields<1>;
    const SCHEMA: <Self::Fields as segment::Layout>::Schema<'static> = &Schema::new(
        Order::Ordered,
        [Field::new(
            b"value",
            if SEGMENTED {
                Projection::Segments
            } else {
                Projection::Scalar
            },
        )],
    );

    fn start<'d>(doc: Document<'d, Self::Fields>, _: ()) -> Self::State<'d> {
        let value = doc
            .field(0)
            .and_then(|value| value.ok_or(sark_json::Error::Invalid)?.raw())
            .map(Self)
            .map_err(parsing::Error::from);
        Ready::try_new(value, doc)
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
    }
}

pub struct Projected<const CANCEL: bool = false> {
    pub pending: usize,
}

pub struct ProjectState<'d, const CANCEL: bool = false> {
    project: Project<'d, <Projected<CANCEL> as Decode>::Fields>,
    pending: usize,
}

fn check_cancelled<'d, T, S: segment::Materialize<'d, T>>(
    mut worker: S,
) -> Result<(), parsing::Error<'d>> {
    assert!(worker.release(&mut 0).is_pending());
    match worker.step(NonZero::<usize>::MAX) {
        Poll::Pending => {
            assert!(worker.release(&mut 0).is_ready());
            Ok(())
        }
        Poll::Ready(Ok(_)) => Err(sark_json::Error::Invalid.into()),
        Poll::Ready(Err(error)) => Err(error),
    }
}

impl<'d, const CANCEL: bool> ProjectState<'d, CANCEL> {
    fn select(&mut self) -> Result<(), parsing::Error<'d>> {
        if CANCEL {
            for nested in [false, true] {
                assert!(self.project.select(0)?);
                let Poll::Ready(ControlFlow::Break((_, _, input))) =
                    self.project.poll(&mut PROJECT.len())?
                else {
                    return Err(sark_json::Error::Invalid.into());
                };
                if nested {
                    check_cancelled(segment::Nested::<Number>::admitted(input, ()))?;
                } else {
                    check_cancelled(Frames::<()>::admitted(input, ()))?;
                }
            }
        }
        if !self.project.select(0)? {
            return Err(sark_json::Error::Invalid.into());
        }
        Ok(())
    }
}

impl<const CANCEL: bool> Decode for Projected<CANCEL> {
    type State<'d> = ProjectState<'d, CANCEL>;
    type Fields = segment::Fields<1>;
    const SCHEMA: <Self::Fields as segment::Layout>::Schema<'static> = RawField::<true>::SCHEMA;

    fn start<'d>(doc: Document<'d, Self::Fields>, _: ()) -> Self::State<'d> {
        ProjectState {
            project: doc.project(()),
            pending: 0,
        }
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
    }
}

impl<'d, const CANCEL: bool> segment::Materialize<'d, Projected<CANCEL>>
    for ProjectState<'d, CANCEL>
{
    fn step(
        &mut self,
        budget: NonZero<usize>,
    ) -> Poll<Result<Projected<CANCEL>, parsing::Error<'d>>> {
        let mut left = budget.get();
        if self.pending == 0 {
            self.select()?;
        }
        if CANCEL && self.pending != 0 {
            if self.pending <= 3 {
                let _ = self.project.retire(&mut 0);
            }
            let _ = self.project.retire(&mut left);
        } else if let Poll::Ready(phase) = self.project.poll(&mut left)? {
            assert!(phase.is_break());
            return Poll::Ready(Ok(Projected {
                pending: self.pending,
            }));
        }
        self.pending += 1;
        Poll::Pending
    }

    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.project.retire(budget)
    }
}

pub struct Cancel;

pub struct CancelState<'d> {
    state: <Sequence as Decode>::State<'d>,
    released: bool,
}

impl Decode for Cancel {
    type State<'d> = CancelState<'d>;
    type Fields = <Sequence as Decode>::Fields;
    const SCHEMA: <Self::Fields as segment::Layout>::Schema<'static> = <Sequence as Decode>::SCHEMA;

    fn start<'d>(doc: Document<'d, Self::Fields>, _: ()) -> Self::State<'d> {
        CancelState {
            state: <Sequence as Decode>::start(doc, ()),
            released: false,
        }
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
    }
}

impl<'d> segment::Materialize<'d, Cancel> for CancelState<'d> {
    fn step(&mut self, budget: NonZero<usize>) -> Poll<Result<Cancel, parsing::Error<'d>>> {
        if !self.released {
            let _ = self.release(&mut 0);
            let _ = self.release(&mut budget.get());
            self.released = true;
            return Poll::Pending;
        }
        segment::Materialize::step(&mut self.state, budget).map_ok(|_| Cancel)
    }

    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        segment::Materialize::release(&mut self.state, budget)
    }
}

pub const COPIED: &[u8] = &[b'x'; 128];
pub const MESSAGE: [&[u8]; 3] = [b"{\"message\":\"", COPIED, b"\"}"];
pub const ARRAY: [&[u8]; 3] = [br#"{"values":[""#, COPIED, br#""]}"#];
pub const ESCAPED_ARRAY: &[u8] =
    r#"{"values":["é€🙂prefix\n\t\uD83D\uDE00suffix\\\"tail"]}"#.as_bytes();
pub const ESCAPED_VALUE: &[u8] = "é€🙂prefix\n\t\u{1f600}suffix\\\"tail".as_bytes();

impl Decode for Compound {
    type State<'d> = Ready<'d, Self, Self::Fields>;

    type Fields = segment::Fields<1>;
    const SCHEMA: <Self::Fields as segment::Layout>::Schema<'static> =
        &Schema::new(Order::Ordered, [Field::new(b"value", Projection::None)]);

    fn start<'d>(doc: Document<'d, Self::Fields>, _: ()) -> Self::State<'d> {
        Ready::new(Self, doc)
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
    }
}

impl<const N: usize> Decode for Number<N> {
    type State<'d> = Ready<'d, Self, Self::Fields>;
    type Fields = segment::Fields<N>;
    const SCHEMA: <Self::Fields as segment::Layout>::Schema<'static> = &Schema::new(
        if N == 1 {
            Order::Ordered
        } else {
            Order::Unordered
        },
        {
            let mut fields = [Field::new(b"valuez", Projection::None); N];
            fields[N - 1] = Field::new(b"value", Projection::Scalar);
            fields
        },
    );

    fn start<'d>(doc: Document<'d, Self::Fields>, _: ()) -> Self::State<'d> {
        let value = doc
            .field(N - 1)
            .and_then(|value| value.ok_or(sark_json::Error::Invalid)?.u64())
            .map(|value| Self { value })
            .map_err(parsing::Error::from);
        Ready::try_new(value, doc)
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
    }
}

impl Compound {
    pub fn arrays(depth: NonZero<usize>) -> Vec<u8> {
        let depth = depth.get();
        let mut value = Vec::with_capacity(depth * 2);
        value.resize(depth, b'[');
        value.resize(depth * 2, b']');
        value
    }

    pub fn object(depth: NonZero<usize>) -> Vec<u8> {
        let mut value = b"{\"value\":".to_vec();
        value.extend(Self::arrays(depth));
        value.push(b'}');
        value
    }
}

#[sark_json::json(ordered)]
pub struct Scalars {
    #[field(raw)]
    pub a: sark_json::Token<3>,
    #[field(raw)]
    pub b: sark_json::Token<3>,
    #[field(raw)]
    pub c: sark_json::Token<3>,
    #[field(raw)]
    pub d: sark_json::Token<3>,
    #[field(raw)]
    pub e: sark_json::Token<3>,
    #[field(raw)]
    pub f: sark_json::Token<3>,
    #[field(raw)]
    pub g: sark_json::Token<3>,
    #[field(raw)]
    pub h: sark_json::Token<3>,
}

#[sark_json::json(ordered)]
pub struct Rows {
    #[field(seq, nested)]
    pub rows: Vec<decode::Number>,
}

#[sark_json::json(ordered)]
pub struct RawRows {
    #[field(seq, nested)]
    pub rows: Vec<RawSequence>,
}

pub const SCALARS: &[u8] = br#"{"a":[1],"b":[1],"c":[1],"d":[1],"e":[1],"f":[1],"g":[1],"h":[1]}"#;
pub const COMPOUND: &[u8] = br#"{"values":["first","second"]}"#;
pub const PROJECT: &[u8] = br#"{"value":[]}"#;
pub const VALUES: [&[u8]; 2] = [b"first", b"second"];
pub const NESTED: &[u8] = br#"{"rows":[{"value":1},{"value":2}]}"#;
pub const EMPTY_ROWS: &[u8] = br#"{"rows":[]}"#;
pub const INVALID_FIRST: &[u8] = b"!...............................";
pub const INVALID_AFTER_VALUE: &[u8] = br#"{"value":123}!trailing"#;
pub const INVALID_MATERIALIZE: &[u8] =
    br#"{"values":["first","second","third","fourth","fifth","sixth","seventh","eighth","bad\n"]}"#;
pub const INVALID_FRAMES: &[u8] =
    br#"{"values":["first","second","third","fourth","fifth","sixth","seventh","eighth",0]}"#;
pub const INVALID_NESTED: &[u8] =
    br#"{"rows":[{"values":["first","second","third","fourth","fifth","sixth","seventh","eighth"]},{}]}"#;
