use crate::common;
use dope::timer;
use dope_manifold::io;
use sark::{head, reply, request};
use std::ops;

/// keeps its body for so long, whether its peer stays or goes, and says how long it was
#[derive(Clone, Copy, Debug)]
pub(crate) struct Hold {
    size: usize,
    until: timer::Due,
}

#[derive(Clone, Copy)]
pub(super) struct Page(pub(super) u64);

impl Hold {
    pub(super) fn turn<'d, 'p, I: io::Io<'d, Peer = ()>, P: reply::Plan>(
        self,
        io: &mut I,
        pen: reply::Pen<'p, P>,
    ) -> ops::ControlFlow<Option<timer::Due>, reply::Sent> {
        use sark::Response as _;
        if !self.until.is_past(io.now()) {
            return ops::ControlFlow::Break(Some(self.until));
        }
        let out = reply::Out::new(pen, io.space());
        ops::ControlFlow::Continue(self.size.to_string().send(out))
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
        let due = seat.now.after(Span::ms(self.0));
        seat.work.0.hold = Some(Hold {
            size: req.body.len(),
            until: due,
        });
        ops::ControlFlow::Break(sark::Wait { due, kept: None })
    }
}
