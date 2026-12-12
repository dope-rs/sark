use sark_grpc::{
    Code,
    message::Frame,
    protocol::request,
    server::call::{Response, Service},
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

impl Service for App {
    type Message = SumReply;
    type Stream = Replies;

    fn route(head: request::Head) -> Result<Self, Code> {
        match head.path() {
            b"/benchmark.BenchmarkService/GetSum" => Ok(Self::Unary),
            b"/benchmark.BenchmarkService/StreamSum" => Ok(Self::Stream),
            _ => Err(Code::Unimplemented),
        }
    }

    fn respond(&self, request: Frame<'_>) -> Result<Response<SumReply, Replies>, Code> {
        Ok(match self {
            Self::Unary => {
                let body: SumRequest = request.decode()?;
                Response::Unary(SumReply {
                    result: body.a.wrapping_add(body.b),
                })
            }
            Self::Stream => {
                let body: StreamReq = request.decode()?;
                Response::Stream(Replies {
                    result: body.a.wrapping_add(body.b),
                    remaining: body.count.max(0) as u32,
                })
            }
        })
    }
}
