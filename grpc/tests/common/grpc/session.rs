use std::mem::MaybeUninit;

use o3::{base::cell::region, buffer, depot::index::set};
use prost::Message;

use sark_grpc::{
    Code,
    protocol::request,
    server::{
        call,
        config::{Call, Limits},
        runtime::state,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, prost::Message)]
#[prost(skip_debug)]
pub struct SumRequest {
    #[prost(int32, tag = "1")]
    pub a: i32,
    #[prost(int32, tag = "2")]
    pub b: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, prost::Message)]
#[prost(skip_debug)]
pub struct StreamReq {
    #[prost(int32, tag = "1")]
    pub a: i32,
    #[prost(int32, tag = "2")]
    pub b: i32,
    #[prost(int32, tag = "3")]
    pub count: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, prost::Message)]
#[prost(skip_debug)]
pub struct SumReply {
    #[prost(int32, tag = "1")]
    pub result: i32,
}

// SAFETY: this immutable derived int32 message writes exactly its encoded_len.
unsafe impl buffer::raw::Initializer for &SumReply {
    fn len(&self) -> usize {
        Message::encoded_len(*self)
    }

    unsafe fn initialize(self, mut target: &mut [MaybeUninit<u8>]) {
        self.encode_raw(&mut target);
    }
}

pub struct Replies {
    result: i32,
    remaining: u32,
}

impl Iterator for Replies {
    type Item = SumReply;

    fn next(&mut self) -> Option<Self::Item> {
        self.remaining = self.remaining.checked_sub(1)?;
        let result = self.result;
        self.result = self.result.wrapping_add(1);
        Some(SumReply { result })
    }
}

#[repr(u8)]
#[derive(Clone, Copy)]
pub enum App {
    Unary,
    Stream,
}

// SAFETY: respond consumes this call's Input and installs its charged Unary, ready Stream,
// or Status at Head without republishing semantic work.
unsafe impl<'d> call::raw::Application<'d> for App {
    type Producer = Replies;
    type Trailers = ();

    fn route(head: request::Head) -> Result<Self, Code> {
        match head.path() {
            b"/benchmark.BenchmarkService/GetSum" => Ok(Self::Unary),
            b"/benchmark.BenchmarkService/StreamSum" => Ok(Self::Stream),
            _ => Err(Code::Unimplemented),
        }
    }

    unsafe fn respond_call<'id>(
        mut call: call::raw::Reply<'id, '_, 'd, Self>,
        mut ready: region::Value<
            region::Identity<'id>,
            set::Entry<&'_ set::State<Call, usize, 3>, Call, usize, 3>,
        >,
        mut io: region::Value<region::Identity<'id>, &'_ mut state::raw::Io<'d>>,
        limits: &Limits,
    ) {
        let result = match unsafe { call.route() } {
            Self::Unary => match unsafe { call.complete::<SumRequest>(&mut ready, &mut io) } {
                Ok(message) => {
                    let reply = SumReply {
                        result: message.a.wrapping_add(message.b),
                    };
                    unsafe { call.unary(&mut io, &reply, limits) }
                }
                Err(code) => Err(code),
            },
            Self::Stream => {
                let frame = unsafe { call.take(&mut ready, &mut io) };
                match frame
                    .and_then(|frame| StreamReq::decode(frame.cursor()).map_err(|_| Code::Internal))
                {
                    Ok(message) => {
                        unsafe {
                            call.stream(
                                Replies {
                                    result: message.a.wrapping_add(message.b),
                                    remaining: message.count.max(0) as u32,
                                },
                                ready,
                            )
                        };
                        Ok(())
                    }
                    Err(code) => Err(code),
                }
            }
        };
        if let Err(code) = result {
            // SAFETY: Input was consumed; failed encoding has no owned Pending bytes.
            unsafe { call.status(code) };
        }
    }
}
