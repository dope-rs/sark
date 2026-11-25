use dope::core::driver::route::KeyTag;
use crate::client::{call::bidi, manifold::handle};

pub type Send<'app, 'life, 'd, P, ID = KeyTag<0>> =
    handle::Call<'app, 'life, 'd, P, bidi::Send<'d>, ID>;
