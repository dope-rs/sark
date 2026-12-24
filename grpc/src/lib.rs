//! gRPC whose methods are fibers; `sark-grpc-build` writes each `Method` of a `.proto`
//!
//! ```
//! # use sark_grpc::*;
//! use sark_grpc::{Method, Sender, Status, Streaming};
//!
//! const HELLO: Method<String, String> = Method::new("/greeting.Greeter/Hello");
//! const GREET: Method<Streaming<String>, Streaming<String>> =
//!     Method::new("/greeting.Greeter/Greet");
//!
//! #[derive(sark::Server)]
//! #[server(inputs = std::net::SocketAddr, h2c = *inputs)]
//! struct Site;
//!
//! #[derive(sark::Headers)]
//! struct Meta {
//!     x_id: String,
//! }
//!
//! #[sark::routes]
//! impl Site {
//!     #[rpc(HELLO)]
//!     fn hello(#[header("x-id")] x_id: String, name: String) -> (Meta, String) {
//!         (Meta { x_id }, format!("Hello, {name}"))
//!     }
//!
//!     #[rpc(GREET)]
//!     async fn greet(
//!         mut names: Streaming<String>,
//!         mut out: Sender<String>,
//!     ) -> Result<(), Status> {
//!         while let Some(name) = names.message().await? {
//!             if name.is_empty() {
//!                 return Err(Status::invalid_argument("no name"));
//!             }
//!             out.send(format!("Hello, {name}")).await?;
//!         }
//!         Ok(())
//!     }
//! }
//! # fn main() {}
//! ```

use sark::reply;

mod ask;
mod say;
mod wire;

pub use ask::{
    call::Call, input::Input, method::Method, missing::Missing, refused::Refused,
    streaming::Streaming,
};
pub use sark_gen::Front;
pub use say::{code::Code, end::End, reply::Reply, sender::Sender, status::Status};
pub use wire::{
    field::Field,
    fields::Fields,
    front::Front,
    reader::{Any, Known, Reader},
    sink::Sink,
    writer::Writer,
};

static MEDIA: reply::Media = reply::Media::new("application/grpc");
