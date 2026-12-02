use std::mem::MaybeUninit;

use sark_core::manifold::stream::Boundary;
use sark_grpc::{Code, server::call};
use sark_h2::server::app;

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
pub struct StreamRequest {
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
unsafe impl o3::buffer::raw::Initializer for &SumReply {
    fn len(&self) -> usize {
        prost::Message::encoded_len(*self)
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        // SAFETY: the caller retained this message and its exact admitted encoded extent.
        let _ = unsafe { sark_grpc::encode::raw::encode(self, target) };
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

fn get_sum(body: SumRequest) -> SumReply {
    SumReply {
        result: body.a.wrapping_add(body.b),
    }
}

fn stream_sum(body: StreamRequest) -> Replies {
    Replies {
        result: body.a.wrapping_add(body.b),
        remaining: body.count.max(0) as u32,
    }
}

pub struct App;

#[repr(u8)]
#[derive(Clone, Copy)]
pub enum Route {
    GetSum,
    StreamSum,
}

// SAFETY: begin publishes only Input or initial Status; respond consumes Input and
// installs charged Unary, ready Stream, or Status at Head, without republishing semantic work.
unsafe impl<'d> app::Application<'d> for App {
    type Call = call::State<'d, Route, Replies>;
    type CallIo = sark_grpc::server::runtime::state::Io<'d>;
    type CallIndex = sark_grpc::server::config::Call;
    type CallHead = sark_grpc::protocol::request::Head;
    type CallLimits = sark_grpc::server::config::Limits;

    unsafe fn begin_call<'id>(
        head: Self::CallHead,
        limits: &Self::CallLimits,
        call: app::Begin<'id, '_, '_, Self::Call>,
        ready: app::Ready<'id, '_, Self::CallIndex>,
        boundary: Boundary,
    ) {
        let route = match head.path() {
            b"/benchmark.BenchmarkService/GetSum" => Route::GetSum,
            b"/benchmark.BenchmarkService/StreamSum" => Route::StreamSum,
            _ => {
                drop(head);
                unsafe { call::raw::reject(call, Code::Unimplemented) };
                return;
            }
        };
        drop(head);
        // SAFETY: this original vacancy and ready entry share their selected call.
        unsafe { call::raw::input(call, route, limits.bytes(), boundary, ready) };
    }

    unsafe fn respond_call<'id>(
        mut call: app::Slot<'id, '_, Self::Call>,
        mut ready: app::Ready<'id, '_, Self::CallIndex>,
        mut io: app::Io<'id, '_, Self::CallIo>,
        limits: &Self::CallLimits,
    ) {
        let result = match unsafe { call::raw::route(&mut call) } {
            Route::GetSum => match unsafe {
                call::raw::complete::<SumRequest, _, _, _>(&mut call, &mut ready, &mut io)
            } {
                Ok(message) => {
                    let reply = get_sum(message);
                    unsafe { call::raw::unary(&mut call, &mut io, &reply, limits) }
                }
                Err(code) => Err(code),
            },
            Route::StreamSum => match unsafe {
                call::raw::complete::<StreamRequest, _, _, _>(&mut call, &mut ready, &mut io)
            } {
                Ok(message) => {
                    unsafe { call::raw::stream(&mut call, stream_sum(message), ready) };
                    Ok(())
                }
                Err(code) => Err(code),
            },
        };
        if let Err(code) = result {
            // Input was consumed; failed encoding has no owned Pending bytes.
            unsafe { call::raw::status(&mut call, code) };
        }
    }
}
