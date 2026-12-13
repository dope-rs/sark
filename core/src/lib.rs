//! Fiber-free request projection, route contracts, and synchronous dispatch.

pub use o3;
/// Derives decoding/encoding on nongeneric structs; `encode`/`try_encode` also accept generics.
/// `seq, nested` accepts `&Owner: IntoIterator` of owned/borrowed encoders; decoding requires `Vec<T>`.
/// Exact writes are checked independently of sizing, even if the owner changes between traversals.
pub use sark_gen::json;

pub mod body;
pub mod decode;
pub mod http;
pub mod json;
pub mod life;
pub mod manifold;
pub mod request;
pub mod route;
