use crate::common;
use dope::timer;
use sark::{head, reply, request};
use std::ops;

/// keeps its body for so long, whether its peer stays or goes, and says how long it was, with so many blanks behind it
#[derive(Clone, Copy, Debug)]
pub(crate) struct Hold {
    size: usize,
    until: timer::Due,
    most: usize,
}

/// so many milliseconds, and how many blanks
#[derive(Clone, Copy)]
pub(super) struct Page {
    span: u64,
    most: usize,
}

impl Page {
    /// of `900` or `900/2000000`
    pub(super) fn read(path: &[u8]) -> Option<Self> {
        let mut parts = str::from_utf8(path).ok()?.split('/');
        Some(Self {
            span: parts.next()?.parse().ok()?,
            most: parts.next().map_or(Ok(0), str::parse).ok()?,
        })
    }
}

impl Hold {
    pub(super) fn turn(
        self,
        now: timer::Tick,
        out: reply::Out<'_, impl reply::Carrier>,
    ) -> ops::ControlFlow<Option<timer::Due>, reply::Sent> {
        use sark::Response as _;
        if !self.until.is_past(now) {
            return ops::ControlFlow::Break(Some(self.until));
        }
        let said = self.size.to_string() + &" ".repeat(self.most);
        ops::ControlFlow::Continue(said.send(out))
    }
}

impl<'d> sark::Page<'d, common::Site> for Page {
    const ROUTE: &'static str = "/hold/{span}";
    const SHAPE: sark::Shape = sark::Shape {
        body: Some(request::Media::Json),
        most: 8 << 20,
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
        use dope::timer::Span;
        let seat = seat.into().expect("a seat");
        let due = seat.seen.now.after(Span::ms(self.span));
        seat.work.0.hold = Some(Hold {
            size: req.body.len(),
            until: due,
            most: self.most,
        });
        ops::ControlFlow::Break(sark::Wait { due, kept: None })
    }
}
