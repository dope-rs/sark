use sark_core::http::payload::{fixed, response::status};

pub mod headers;

use headers::Reply;

#[sark_fiber::handler]
pub(crate) async fn use_std(request: headers::Request) -> Reply<'d> {
    let values: Vec<usize> = vec![1, 2, 3];
    let text: String = format!("{}", 7);
    let matched: bool = matches!(values.as_slice(), [1, 2, 3]);
    let valid = matched
        && text == "7"
        && request.__sark_m.as_ref() == b"a"
        && request.__sark_mode.as_ref() == b"abc"
        && request.eight.as_ref() == b"abcdefg";
    Reply {
        status: if valid {
            status::Code::OK
        } else {
            status::Code::INTERNAL_SERVER_ERROR
        },
        body: if valid {
            fixed::Body::new(b"ok")
        } else {
            fixed::Body::new(b"invalid")
        },
    }
}

#[sark_fiber::handler]
pub(crate) async fn keep_nested() -> Reply<'d> {
    let nested = |body: &[u8]| {
        if body == b"early" {
            return status::Code::OK;
        }
        status::Code::INTERNAL_SERVER_ERROR
    };
    let status = nested(b"early");
    if status == status::Code::OK {
        return Reply {
            status,
            body: fixed::Body::new(b"early"),
        };
    }
    Reply {
        status,
        body: fixed::Body::new(b"tail"),
    }
}

sark_fiber::define_route! {
    pub(crate) HygieneRoutes: () => {
        GET "/standard" => request(header) async(capacity = 1, body = discarded) use_std,
        GET "/early" => async(capacity = 1, body = discarded) keep_nested,
    }
}
