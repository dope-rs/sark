use o3::buffer::resident::bound;
use sark_http::payload::response::dispatch;

use crate::server::service::{Request, Route};

/// Synchronous handler whose output remains in the request's lifetime domain.
pub trait Handler: Sized {
    type Output<'req, 'd>: dispatch::Response<
        'req, 'd, Route<Self>, Kind = dispatch::Sync, Stream = dispatch::Never,
    >
    where
        Self: 'req,
        'd: 'req;

    /// Maximum resident backing bytes retained by one response owner.
    type Egress<'d>: bound::Bound + 'd;

    fn handle<'req, 'd>(&'req self, request: Request<'req, 'd>) -> Self::Output<'req, 'd>
    where
        'd: 'req;
}
