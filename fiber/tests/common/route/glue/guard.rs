use std::{cell::Cell, ops::ControlFlow};

use dope_test::harness::observe::VecCellExt as _;
use sark::{Guard, Head};
use sark_http::{
    o3::buffer::resident::bound,
    payload::{fixed, response::status},
};

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Access(Option<Vec<u8>>),
    LogPass,
    Open,
}

pub struct State<'a>(pub &'a Cell<Vec<Event>>);
pub struct AccessLog;

impl<'a> Guard<State<'a>> for AccessLog {
    type Egress<'d> = bound::AtMost<0>;
    type Reply<'req, 'd, Ranges: Copy + 'd>
        = Reply<'d>
    where
        'd: 'req,
        State<'a>: 'req;

    fn check<'req, 'd, Ranges: Copy + 'd>(
        head: Head<'req>,
        state: &'req State<'a>,
    ) -> ControlFlow<Self::Reply<'req, 'd, Ranges>, ()>
    where
        'd: 'req,
        State<'a>: 'req,
    {
        state.0.push(Event::Access(head.path().map(<[u8]>::to_vec)));
        ControlFlow::Continue(())
    }
}

pub struct Deny;

impl<'a> Guard<State<'a>> for Deny {
    type Egress<'d> = bound::AtMost<0>;
    type Reply<'req, 'd, Ranges: Copy + 'd>
        = Reply<'d>
    where
        'd: 'req,
        State<'a>: 'req;

    fn check<'req, 'd, Ranges: Copy + 'd>(
        _: Head<'req>,
        _: &'req State<'a>,
    ) -> ControlFlow<Self::Reply<'req, 'd, Ranges>, ()>
    where
        'd: 'req,
        State<'a>: 'req,
    {
        ControlFlow::Break(Reply {
            status: status::Code::UNAUTHORIZED,
            body: fixed::Body::new(b""),
        })
    }
}

#[sark_fiber::response(raw)]
pub struct Reply<'d> {
    status: status::Code,
    body: fixed::Body<'d>,
}

#[sark_fiber::handler]
pub(crate) fn log_pass<'a>(state: &State<'a>) -> Reply<'d> {
    state.0.push(Event::LogPass);
    Reply {
        status: status::Code::OK,
        body: fixed::Body::new(b"log-pass"),
    }
}

#[sark_fiber::handler]
pub(crate) fn open<'a>(state: &State<'a>) -> Reply<'d> {
    state.0.push(Event::Open);
    Reply {
        status: status::Code::OK,
        body: fixed::Body::new(b"open"),
    }
}

sark_fiber::define_route! {
    pub(crate) GuardDispatch: State<'a> => {
        scope "" guard (AccessLog,) => [
            GET "/log-pass" => log_pass,
        ],
        scope "/protected" guard (Deny,) => [
            GET "/secret" => open,
        ],
        scope "/nested" guard (AccessLog,) => {
            scope "/inner" guard (Deny,) => [
                GET "/x" => open,
            ],
        },
        GET "/open" => open,
        HEAD "/open" => open,
    }
}
