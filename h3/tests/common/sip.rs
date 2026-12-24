use crate::common;
use dope::timer;
use dope_manifold::io;
use sark::{head, reply, request};
use std::ops;

/// reads so many bytes at once, rests so long between, stays so long behind the last, and says how many they were
#[derive(Clone, Copy, Default)]
pub(crate) struct Sip {
    most: usize,
    rest: u64,
    stay: u64,
    /// it says how many lay before it at once
    peeks: bool,
    came: usize,
    saw: usize,
    next: Option<timer::Due>,
}

/// the byte of a body that stands there
pub(crate) const fn byte(at: usize) -> u8 {
    ((at * 31) >> 3) as u8
}

impl Sip {
    /// of `64000/20/0`: so many bytes, so many milliseconds twice; behind them `/saw`
    pub(super) fn read(path: &[u8]) -> Option<Self> {
        let mut parts = str::from_utf8(path).ok()?.split('/');
        Some(Self {
            most: parts.next()?.parse().ok()?,
            rest: parts.next()?.parse().ok()?,
            stay: parts.next()?.parse().ok()?,
            peeks: parts.next() == Some("saw"),
            ..Self::default()
        })
    }

    pub(super) const fn is_blank(&self) -> bool {
        self.most == 0
    }

    pub(super) fn turn<'d, 'p, I: io::Io<'d, Peer = ()>, P: reply::Plan>(
        &mut self,
        io: &mut I,
        pen: reply::Pen<'p, P>,
    ) -> ops::ControlFlow<sark::Pause, reply::Sent> {
        use dope::timer::Span;
        use dope_manifold::io::Step;
        use sark::Response as _;
        let (now, ended) = (io.now(), io.is_ended());
        let pause = |step, due| ops::ControlFlow::Break(sark::Pause { step, due });
        if let Some(next) = self.next
            && !next.is_past(now)
        {
            return pause(Step::Wait, next);
        }
        let (mut input, mut space) = io.split(());
        self.saw = self.saw.max(input.bytes().len());
        let size = input.bytes().len().min(self.most);
        for (at, came) in (self.came..).zip(input.take(size).expect("bytes")) {
            assert_eq!(*came, byte(at), "{at}");
        }
        self.came += size;
        let is_dry = input.is_empty();
        if ended && is_dry && self.stay != 0 {
            use std::mem::take;
            let next = now.after(Span::ms(take(&mut self.stay)));
            self.next = Some(next);
            return pause(Step::Wait, next);
        }
        if ended && is_dry {
            let said = if self.peeks { self.saw } else { self.came };
            let out = reply::Out::new(pen, &mut space);
            return ops::ControlFlow::Continue(said.to_string().send(out));
        }
        self.next = (size * self.rest as usize != 0).then(|| now.after(Span::ms(self.rest)));
        let due = self.next.unwrap_or(timer::Due::NONE);
        pause(if is_dry { Step::Read } else { Step::Wait }, due)
    }
}

impl<'d> sark::Page<'d, common::Site> for Sip {
    const ROUTE: &'static str = "/sip/{most}/{rest}/{stay}";
    const SHAPE: sark::Shape = sark::Shape {
        body: Some(request::Media::Json),
        most: 64 << 20,
        flows: true,
        ..sark::Shape::BLANK
    };
    const WAITS: bool = true;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut common::Host<'d>,
        seat: impl Into<Option<sark::Seat<'w, 'd, common::Task>>>,
        _: &request::Request<'a>,
        (): (),
        _: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        let seat = seat.into().expect("a seat");
        seat.work.0.sip = self;
        ops::ControlFlow::Break(sark::Wait::NONE)
    }
}
