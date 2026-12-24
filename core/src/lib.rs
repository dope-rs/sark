//! what every HTTP protocol of sark shares

use std::result;

mod app;
mod clock;
mod error;
pub mod files;
pub mod head;
pub mod http;
pub mod json;
mod link;
mod listener;
pub mod pack;
mod peer;
pub mod press;
pub mod reply;
pub mod request;
mod status;
mod verb;

pub use app::{
    App, again::Again, around::Around, gone::Gone, host::Host, page::Page, seat::Seat,
    shape::Shape, spare::Spare, visit::Visit, wait::Wait,
};
pub use clock::{Clock, date::Date};
pub use dope::timer::Due;
pub use dope_manifold::io::Pause;
pub use error::{Error, fixed::Fixed, refusal::Refusal};
pub use head::Coding;
pub use json::{Decode, Encode};
pub use link::{Link, begun::Begun, way::Way};
pub use listener::Listener;
pub use peer::{cost::Cost, pile::Pile, quota::Quota, room::Room, share::Share, spent::Spent};
pub use reply::{Response, Text};
pub use sark_gen::{
    Cookie, Decode, Encode, Error, Form, Headers, Query, Server, error, header, layer, routes, text,
};
pub use status::Status;
pub use verb::{Verb, allow::Allow};

pub type Result<T> = result::Result<T, Error>;
