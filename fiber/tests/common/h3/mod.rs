use dope_quic::runtime::endpoint::{self, owner};

type Host<'d, const ID: u8, H, B = Vec<u8>, A = endpoint::Idle> = endpoint::Endpoint<
    'd,
    ID,
    endpoint::Bundle<H, A, owner::Owned, endpoint::Native<'d, ID, H, B>>,
>;

pub mod apps;

mod client;
pub(crate) use client::Client;

pub mod sessions;

pub mod probe;

pub mod proof;

mod runtime;

pub(crate) mod native;
