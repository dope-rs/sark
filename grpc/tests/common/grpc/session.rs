use std::mem::MaybeUninit;

use o3::{base::cell::region, buffer, depot::index::set, mem::slot};
use prost::Message;

use sark_core::manifold::{schedule, stream::Boundary};
use sark_grpc::{
    Code, encode,
    protocol::request,
    server::{
        call,
        config::{Call, Limits},
        runtime::state,
    },
};
use sark_h2::{conn::DataBlock, stream::Key};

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

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        // SAFETY: the caller retained this message and its exact admitted encoded extent.
        let _ = unsafe { encode::raw::encode(self, target) };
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

pub struct App;

#[repr(u8)]
#[derive(Clone, Copy)]
pub enum Route {
    Unary,
    Stream,
}

// SAFETY: begin publishes only Input or initial Status; respond consumes Input and
// installs charged Unary, ready Stream, or Status at Head, without republishing semantic work.
unsafe impl<'d> call::raw::Application<'d> for App {
    type Call = call::raw::State<'d, Route, Replies>;

    unsafe fn begin_call<'id>(
        head: request::Head,
        limits: &Limits,
        call: region::Value<
            region::Identity<'id>,
            slot::Occupied<'_, schedule::Vacant<'_, Key, Self::Call, DataBlock, 7>>,
        >,
        ready: region::Value<
            region::Identity<'id>,
            set::Entry<&'_ set::State<Call, usize, 3>, Call, usize, 3>,
        >,
        boundary: Boundary,
    ) {
        let route = match head.path() {
            b"/benchmark.BenchmarkService/GetSum" => Route::Unary,
            b"/benchmark.BenchmarkService/StreamSum" => Route::Stream,
            _ => {
                drop(head);
                unsafe { Self::Call::reject(call, Code::Unimplemented) };
                return;
            }
        };
        drop(head);
        // SAFETY: this original vacancy and ready entry share their selected call.
        unsafe { Self::Call::begin(call, route, limits.bytes(), boundary, ready) };
    }

    unsafe fn respond_call<'id>(
        mut call: region::Value<region::Identity<'id>, slot::raw::Vacant<'_, Self::Call>>,
        mut ready: region::Value<
            region::Identity<'id>,
            set::Entry<&'_ set::State<Call, usize, 3>, Call, usize, 3>,
        >,
        mut io: region::Value<region::Identity<'id>, &'_ mut state::raw::Io<'d>>,
        limits: &Limits,
    ) {
        let result = match unsafe { Self::Call::route(&mut call) } {
            Route::Unary => {
                match unsafe { Self::Call::complete::<SumRequest>(&mut call, &mut ready, &mut io) }
                {
                    Ok(message) => {
                        let reply = SumReply {
                            result: message.a.wrapping_add(message.b),
                        };
                        unsafe { Self::Call::unary(&mut call, &mut io, &reply, limits) }
                    }
                    Err(code) => Err(code),
                }
            }
            Route::Stream => {
                match unsafe { Self::Call::complete::<StreamReq>(&mut call, &mut ready, &mut io) } {
                    Ok(message) => {
                        unsafe {
                            Self::Call::stream(
                                &mut call,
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
            unsafe { Self::Call::status(&mut call, code) };
        }
    }
}
