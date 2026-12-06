use o3::alloc;
use std::io::Error;

use sark_grpc::Status;
use sark_h2::conn::{self, config};
use sark_http::field;

#[derive(Debug)]
pub enum Failure {
    Response(Status),
    Io(Error),
    Encode(alloc::Error),
    Settings,
    Config(config::Error),
    Protocol(conn::Error),
    Field(field::Error),
}
