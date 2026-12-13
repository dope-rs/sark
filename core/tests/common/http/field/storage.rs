use sark_core::http::field::storage::Constant;

pub struct Auth;

impl Constant for Auth {
    const VALUE: &'static str = "Authorization";
}
