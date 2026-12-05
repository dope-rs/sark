use o3::{
    buffer::storage::Shared,
    mem::slot::{self, Occupied},
};
use std::{mem::MaybeUninit, num::NonZero, ptr, task::Poll};

use crate::common::schema::Sequence;

use sark_json::{
    Raw, parsing,
    segment::{self, Decode, Document, Field, Order, Outcome, Project, Projection, Ready},
};

pub struct Compound;

pub struct Number {
    pub value: u64,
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
    type State<'d> = Ready<'d, Self>;
    const ORDER: Order = Order::Ordered;

    fn fields<'d>() -> &'d [Field<'d>] {
        const {
            &[Field::new(
                b"value",
                if SEGMENTED {
                    Projection::Segments
                } else {
                    Projection::Scalar
                },
            )]
        }
    }

    fn start<'d>(doc: Document<'d>, _: ()) -> Self::State<'d> {
        let value = doc.raw(0).map(Self).map_err(parsing::Error::from);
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
    project: Project<'d>,
    pending: usize,
}

impl<const CANCEL: bool> Decode for Projected<CANCEL> {
    type State<'d> = ProjectState<'d, CANCEL>;
    const ORDER: Order = Order::Ordered;

    fn fields<'d>() -> &'d [Field<'d>] {
        const FIELDS: &[Field<'_>] = &[Field::new(b"value", Projection::Segments)];
        FIELDS
    }

    fn start<'d>(doc: Document<'d>, _: ()) -> Self::State<'d> {
        ProjectState {
            project: doc.project(0),
            pending: 0,
        }
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
    }
}

// SAFETY: project is the sole owning field; Pending restores that exact field.
unsafe impl<'d, const CANCEL: bool> segment::raw::Materialize<'d, Projected<CANCEL>>
    for ProjectState<'d, CANCEL>
{
    fn step<'a>(
        mut owner: Occupied<'a, Self>,
        budget: NonZero<usize>,
    ) -> Outcome<'d, Occupied<'a, Self>, Projected<CANCEL>> {
        let state = owner.get_mut();
        if CANCEL && (1..=3).contains(&state.pending) {
            let mut zero = 0;
            let _ = segment::raw::Materialize::release(&mut state.project, &mut zero);
            let mut left = budget.get();
            let _ = segment::raw::Materialize::release(&mut state.project, &mut left);
            state.pending += 1;
            return Outcome::Pending(owner);
        }
        let pending = state.pending;
        let project = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::from_mut(&mut state.project).cast::<MaybeUninit<Project<'d>>>(),
            )
            .assume_init()
        };
        match segment::raw::Materialize::step(project, budget) {
            Outcome::Pending(project) => {
                drop(project.into_uninit());
                owner.get_mut().pending = pending + 1;
                Outcome::Pending(owner)
            }
            Outcome::Ready(_) => {
                drop(owner.into_uninit());
                Outcome::Ready(Projected { pending })
            }
            Outcome::Failed(error) => {
                drop(owner.into_uninit());
                Outcome::Failed(error)
            }
        }
    }

    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        segment::raw::Materialize::release(&mut self.project, budget)
    }
}

pub struct Cancel;

pub struct CancelState<'d> {
    state: <Sequence as Decode>::State<'d>,
    released: bool,
}

impl Decode for Cancel {
    type State<'d> = CancelState<'d>;
    const ORDER: Order = <Sequence as Decode>::ORDER;

    fn fields<'d>() -> &'d [Field<'d>] {
        <Sequence as Decode>::fields()
    }

    fn start<'d>(doc: Document<'d>, _: ()) -> Self::State<'d> {
        CancelState {
            state: <Sequence as Decode>::start(doc, ()),
            released: false,
        }
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
    }
}

// SAFETY: state is the sole owning field; Pending restores that exact field.
unsafe impl<'d> segment::raw::Materialize<'d, Cancel> for CancelState<'d> {
    fn step<'a>(
        mut owner: Occupied<'a, Self>,
        budget: NonZero<usize>,
    ) -> Outcome<'d, Occupied<'a, Self>, Cancel> {
        let state = owner.get_mut();
        if !state.released {
            let mut zero = 0;
            let _ = segment::raw::Materialize::release(&mut state.state, &mut zero);
            let mut left = budget.get();
            let _ = segment::raw::Materialize::release(&mut state.state, &mut left);
            state.released = true;
            return Outcome::Pending(owner);
        }
        let state = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::from_mut(&mut state.state)
                    .cast::<MaybeUninit<<Sequence as Decode>::State<'d>>>(),
            )
            .assume_init()
        };
        match segment::raw::Materialize::step(state, budget) {
            Outcome::Pending(state) => {
                drop(state.into_uninit());
                Outcome::Pending(owner)
            }
            Outcome::Ready(_) => {
                drop(owner.into_uninit());
                Outcome::Ready(Cancel)
            }
            Outcome::Failed(error) => {
                drop(owner.into_uninit());
                Outcome::Failed(error)
            }
        }
    }

    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        segment::raw::Materialize::release(&mut self.state, budget)
    }
}

pub const COPIED: &[u8] = &[b'x'; 128];
pub const MESSAGE: [&[u8]; 3] = [b"{\"message\":\"", COPIED, b"\"}"];
pub const ARRAY: [&[u8]; 3] = [b"[\"", COPIED, b"\"]"];
pub const ESCAPED_ARRAY: &[u8] = r#"["é€🙂prefix\n\t\uD83D\uDE00suffix\\\"tail"]"#.as_bytes();
pub const ESCAPED_VALUE: &[u8] = "é€🙂prefix\n\t\u{1f600}suffix\\\"tail".as_bytes();

impl Decode for Compound {
    type State<'d> = Ready<'d, Self>;

    const ORDER: Order = Order::Ordered;

    fn fields<'d>() -> &'d [Field<'d>] {
        const FIELDS: &[Field<'_>] = &[Field::new(b"value", Projection::None)];
        FIELDS
    }

    fn start<'d>(doc: Document<'d>, _: ()) -> Self::State<'d> {
        Ready::new(Self, doc)
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
    }
}

impl Decode for Number {
    type State<'d> = Ready<'d, Self>;

    const ORDER: Order = Order::Ordered;

    fn fields<'d>() -> &'d [Field<'d>] {
        const FIELDS: &[Field<'_>] = &[Field::new(b"value", Projection::Scalar)];
        FIELDS
    }

    fn start<'d>(doc: Document<'d>, _: ()) -> Self::State<'d> {
        let value = doc
            .u64(0)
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

pub struct Wide {
    pub value: u64,
}

impl Decode for Wide {
    type State<'d> = Ready<'d, Self>;
    const ORDER: Order = Order::Unordered;

    fn fields<'d>() -> &'d [Field<'d>] {
        const FIELDS: [Field<'static>; 64] = {
            let mut fields = [Field::new(b"other", Projection::None); 64];
            fields[63] = Field::new(b"value", Projection::Scalar);
            fields
        };
        &FIELDS
    }

    fn start<'d>(doc: Document<'d>, _: ()) -> Self::State<'d> {
        let value = doc
            .u64(63)
            .map(|value| Self { value })
            .map_err(parsing::Error::from);
        Ready::try_new(value, doc)
    }

    fn release(&mut self, _: &mut usize) -> Poll<()> {
        Poll::Ready(())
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

pub const SCALARS: &[u8] = br#"{"a":[1],"b":[1],"c":[1],"d":[1],"e":[1],"f":[1],"g":[1],"h":[1]}"#;
pub const COMPOUND: &[u8] = br#"{"values":["first","second"]}"#;
pub const PROJECT: &[u8] = br#"{"value":[1,2,3]}"#;
pub const FRAMES: &[u8] = br#"["first","second"]"#;
pub const VALUES: [&[u8]; 2] = [b"first", b"second"];
pub const NESTED: &[u8] = br#"[{"value":1},{"value":2}]"#;
pub const INVALID_FIRST: &[u8] = b"!...............................";
pub const INVALID_AFTER_VALUE: &[u8] = br#"{"value":123}!trailing"#;
pub const INVALID_MATERIALIZE: &[u8] =
    br#"{"values":["first","second","third","fourth","fifth","sixth","seventh","eighth","bad\n"]}"#;
pub const INVALID_FRAMES: &[u8] =
    br#"["first","second","third","fourth","fifth","sixth","seventh","eighth",!]"#;
pub const INVALID_NESTED: &[u8] =
    br#"[{"values":["first","second","third","fourth","fifth","sixth","seventh","eighth"]},{}]"#;
