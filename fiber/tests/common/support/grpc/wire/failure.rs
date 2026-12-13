use o3::alloc;
use std::{io::Error, ops::ControlFlow};

use sark_core::http::field;
use sark_grpc::{Status, message};
use sark_h2::{
    conn::{self, config},
    frame::numbers::ErrorCode,
    stream::Id,
};

#[derive(Debug)]
pub enum Failure {
    Response(Status),
    Io(Error),
    Encode(alloc::Error),
    Settings,
    Config(config::Error),
    Protocol(conn::Error),
    Field(field::Error),
    Frame(message::Error),
    Fence {
        opaque: [u8; 8],
        sent: bool,
    },
    Send {
        actual: ControlFlow<conn::DataBlock, usize>,
        expected: usize,
    },
    Reset {
        stream: Id,
        code: ErrorCode,
    },
}
