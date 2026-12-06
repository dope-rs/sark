use crate::protocol::section;
use dope::manifold::client::app::request;
use dope::manifold::network::conn::egress::pair;
use o3::base::Either;
use o3::buffer::{pool, resident, segments, storage::Shared};
use sark_h2::conn::machine;
use sark_http::field::metadata::block::Response;
use std::convert::Infallible;

type Output<'d> = Either<pool::Cursor, pair::Source<segments::raw::Data<'d, (), Infallible>>>;
type Requests<'a, 't, 'd, ID> = request::Requests<'a, 't, 'd, Output<'d>, ID>;
type Connection<'d> = machine::Connection<'d, Response, section::Plan, Shared<resident::State<'d>>>;

pub(crate) mod state;

pub mod config;
pub mod io;
pub mod manifold;
pub mod receive;
pub mod session;
