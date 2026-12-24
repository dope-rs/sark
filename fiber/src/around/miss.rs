use crate::run;
use sark::{head, reply, request};
use std::{borrow, ops};

const DAY: u32 = 86400;

#[derive(Clone, Copy)]
pub(super) struct Miss(pub(super) sark::Refusal);

#[derive(sark::Headers)]
pub(super) struct Wanted<'a> {
    access_control_request_headers: Option<borrow::Cow<'a, str>>,
}

#[derive(sark::Headers)]
struct Grant<'a> {
    access_control_allow_methods: sark::Allow,
    access_control_allow_headers: Option<borrow::Cow<'a, str>>,
    access_control_max_age: u32,
}

impl<'d, S: run::Server> sark::Page<'d, S> for Miss {
    const SHAPE: sark::Shape = sark::Shape::BLANK;
    const ROUTE: &'static str = "*";
    const WAITS: bool = false;

    type Held = head::Reads;
    type Asks<'a> = Wanted<'a>;

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut crate::Host<'d, S>,
        _: impl Into<Option<sark::Seat<'w, 'd, <S as sark::App<'d>>::Work>>>,
        request: &request::Request<'a>,
        asks: <Wanted<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::{Response as _, Verb};
        let Self(refusal) = self;
        let sent = match refusal {
            sark::Refusal::Method(allow)
                if S::CORS.is_some() && request.head.verb == Verb::Options =>
            {
                use sark::{Status, request::Argument};
                let wanted = Wanted::take(request, asks).ok();
                let grant = Grant {
                    access_control_allow_methods: allow,
                    access_control_allow_headers: wanted
                        .and_then(|wanted| wanted.access_control_request_headers),
                    access_control_max_age: DAY,
                };
                out.status(Status::NO_CONTENT).with(grant).blank()
            }
            _ => refusal.send(out),
        };
        ops::ControlFlow::Continue(sent)
    }
}
