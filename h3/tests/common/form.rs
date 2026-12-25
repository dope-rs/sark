use crate::common;
use dope_manifold::io;
use sark::{head, reply, request};
use std::{collections, ops, rc};

/// what an answer is made of: its body, a line of its own, what stands behind it, and a line of who sends it along
#[derive(Clone, Copy)]
pub(super) struct Form {
    is_list: bool,
    size: usize,
    line: usize,
    ends: usize,
    along: usize,
}

/// a line `x-pad` of so many letters
struct Pad(usize);

static TWO: reply::Line = reply::Line::new(head::Name::answer("x-pad"), "pp");

/// the same with two, which the compiler knows
struct Two;

/// a file of so many letters, whole or a part of it
#[derive(Clone, Copy)]
pub(super) struct File(pub(super) usize);

/// an answer whose body goes out in pieces of these sizes
#[derive(Clone, Copy)]
pub(super) struct Drip<'a>(pub(super) &'a [u8]);

/// what is still to say of it
#[derive(Default)]
pub(super) struct Drips {
    link: Option<rc::Rc<sark::Link>>,
    sizes: collections::VecDeque<usize>,
}

impl reply::Headers for Pad {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        use sark::reply::Field;
        static PAD: Field = Field::new(head::Name::answer("x-pad"));
        lines.field(&PAD, &"p".repeat(self.0));
    }
}

impl reply::Headers for Two {
    const LINE: Option<&'static reply::Line> = Some(&TWO);

    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.line(&TWO);
    }
}

impl Form {
    /// of `text/63/0/0` or `list/20/7/5/9`: how long its text is or how many it lists, its lines
    pub(super) fn read(path: &[u8]) -> Option<Self> {
        let mut parts = str::from_utf8(path).ok()?.split('/');
        Some(Self {
            is_list: parts.next()? == "list",
            size: parts.next()?.parse().ok()?,
            line: parts.next()?.parse().ok()?,
            ends: parts.next()?.parse().ok()?,
            along: parts.next().unwrap_or("0").parse().ok()?,
        })
    }

    fn page<C: reply::Carrier>(self, out: reply::Out<'_, C>) -> reply::Sent {
        let (line, ends) = (Pad(self.line), Pad(self.ends));
        match (self.line, self.ends) {
            (0, 0) => self.send(out),
            (0, 2) => self.send(out.trailers(Two)),
            (_, 0) => self.send(out.with(line)),
            (0, _) => self.send(out.trailers(ends)),
            _ => self.send(out.with(line).trailers(ends)),
        }
    }

    fn send<C, H, T>(self, out: reply::Out<'_, C, H, T>) -> reply::Sent
    where
        C: reply::Carrier,
        H: reply::Headers,
        T: reply::Headers,
    {
        if self.is_list {
            out.json(&vec![777; self.size])
        } else {
            out.write("t".repeat(self.size))
        }
    }
}

impl<'d> sark::Page<'d, common::Site> for Form {
    const ROUTE: &'static str = "/form/{body}/{size}/{line}/{ends}";
    const SHAPE: sark::Shape = sark::Shape::BLANK;
    const WAITS: bool = false;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut common::Host<'d>,
        _: impl Into<Option<sark::Seat<'w, 'd, common::Task>>>,
        _: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        if self.along == 0 {
            return ops::ControlFlow::Continue(self.page(out));
        }
        use dope_test::http3::Frame;
        use o3::data::bytes::write::Prefix;
        use std::cell::Cell;
        let line = Frame::field("x-along", &"a".repeat(self.along));
        let (line, note) = (Prefix::new(&line, line.len()), Cell::new(None));
        ops::ControlFlow::Continue(self.page(out.along(line, &note)))
    }
}

impl<'d> sark::Page<'d, common::Site> for File {
    const ROUTE: &'static str = "/file/{size}";
    const SHAPE: sark::Shape = sark::Shape {
        terms: true,
        ..sark::Shape::BLANK
    };
    const WAITS: bool = false;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut common::Host<'d>,
        _: impl Into<Option<sark::Seat<'w, 'd, common::Task>>>,
        _: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::{files::Asset, reply::Store};
        let text = Store::new(self.0).shelve(vec![b'f'; self.0]);
        let asset = rc::Rc::new(Asset::new("a.txt", 0, text.into(), [None, None]));
        ops::ControlFlow::Continue(asset.send(out))
    }
}

impl<'d> sark::Page<'d, common::Site> for Drip<'_> {
    const ROUTE: &'static str = "/drip/{sizes}";
    const SHAPE: sark::Shape = sark::Shape {
        writes: true,
        ..sark::Shape::BLANK
    };
    const WAITS: bool = true;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut common::Host<'d>,
        seat: impl Into<Option<sark::Seat<'w, 'd, common::Task>>>,
        req: &request::Request<'a>,
        (): (),
        _: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        let sizes = str::from_utf8(self.0).expect("figures").split(',');
        let seat = seat.into().expect("a seat");
        seat.work.0.drips = Drips {
            link: req.link.cloned(),
            sizes: sizes.map(|size| size.parse().expect("a number")).collect(),
        };
        ops::ControlFlow::Break(sark::Wait::NONE)
    }
}

impl Drips {
    pub(super) fn is_blank(&self) -> bool {
        self.link.is_none() && self.sizes.is_empty()
    }

    /// the head first, then a piece each turn
    pub(super) fn turn<'w>(
        &mut self,
        wire: &mut io::Io<'w, '_, impl io::Out<'w, reply::Owed>>,
        pen: reply::Pen<'_, impl reply::Plan>,
    ) -> ops::ControlFlow<io::Pause, reply::Sent> {
        if let Some(link) = self.link.take() {
            use sark::reply::BYTES;
            link.open(&BYTES, &());
        } else if let Some(size) = self.sizes.pop_front() {
            let piece = vec![b'd'; size];
            wire.out.space().put(&piece).expect("room for a piece");
        }
        if self.sizes.is_empty() {
            use sark::Response as _;
            return ops::ControlFlow::Continue(().send(reply::Out::new(pen, wire.out.space())));
        }
        use dope::timer::Span;
        use dope_manifold::io::Step;
        ops::ControlFlow::Break(Step::Wait.by(wire.seen.now.after(Span::ms(1))))
    }
}
