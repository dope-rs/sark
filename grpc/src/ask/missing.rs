use sark::{head, reply, request};
use sark_fiber::run;
use std::ops;

#[derive(Clone, Copy)]
pub struct Missing;

impl<'d, A: run::Server> sark::Page<'d, A> for Missing {
    const SHAPE: sark::Shape = sark::Shape::BLANK;
    const ROUTE: &'static str = "*";
    const WAITS: bool = false;
    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut sark_fiber::Host<'d, A>,
        _: impl Into<Option<sark::Seat<'w, 'd, <A as sark::App<'d>>::Work>>>,
        request: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
        <A as sark::App<'d>>::Work: 'w,
    {
        use crate::Call;
        use sark::{Refusal, Response as _, reply::Wire};
        ops::ControlFlow::Continue(if Call::admit(request.head).is_err() {
            Refusal::Missing.send(out)
        } else if C::WIRE == Wire::One {
            Refusal::Version.send(out)
        } else {
            use crate::Status;
            let status = Status::unimplemented("unknown method");
            status.send(out).told::<A::Log>("*")
        })
    }
}
