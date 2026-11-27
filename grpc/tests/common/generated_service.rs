use std::{collections::VecDeque, iter};

use sark_grpc::{
    encode::Prost,
    metadata,
    server::service::{
        handler::{modes, output},
        timers, Response,
    },
};

use super::generated::{Record, check_server::Service};

pub struct Check;

impl Service for Check {
    type Stream2 = iter::Once<Record>;
    type Stream3 = Chat;

    fn unary(
        &mut self, request: modes::Request<Record>, _: &mut Response<'_>,
    ) -> Result<Record, sark_grpc::Status> {
        Ok(request.body)
    }

    fn upload<'input>(
        &mut self,
        request: modes::Request<modes::Messages<'_, '_, 'input, Prost<Record>>>,
        _: &mut Response<'_>,
    ) -> Result<Record, sark_grpc::Status> {
        let mut number = 0i32;
        for message in request.body {
            match message {
                Ok(message) => number = number.wrapping_add(message.number),
                Err(status) => return Err(status),
            }
        }
        Ok(Record {
            number,
            data: Vec::new(),
        })
    }

    fn watch(&mut self, request: modes::Request<Record>) -> output::Response<Self::Stream2> {
        output::Response::new(iter::once(request.body))
    }

    fn chat(&mut self, _: output::BidiRequest<'_>) -> output::Response<Self::Stream3> {
        output::Response::new(Chat {
            messages: VecDeque::new(),
            closed: false,
        })
    }
}

pub struct Chat {
    messages: VecDeque<Record>,
    closed: bool,
}

impl output::Bidi<Prost<Record>> for Chat {
    fn message<'a, 'input: 'a>(&mut self, message: Record) {
        self.messages.push_back(message);
    }

    fn trailers(&mut self, _: metadata::Decoded) {
        self.closed = true;
    }
}

impl output::Stream for Chat {
    type Response = Record;
    type Timer = timers::Off;

    fn poll(&mut self, _: &mut timers::Output<'_, '_, '_, Self::Timer>) -> output::Poll<Record> {
        match self.messages.pop_front() {
            Some(message) => output::Poll::Message(message),
            None if self.closed => output::Poll::Complete,
            None => output::Poll::Pending,
        }
    }
}

impl super::generated::unary_only_server::Service for Check {
    fn unary(
        &mut self, request: modes::Request<Record>, reply: &mut Response<'_>,
    ) -> Result<Record, sark_grpc::Status> {
        Service::unary(self, request, reply)
    }
}
