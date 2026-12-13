use std::{convert::Infallible, marker::PhantomData};

use dope::net::link::egress::data;
use o3::buffer::pool;
use sark_core::{
    http::payload::{compress::Gzip, response::headers},
    literal,
};

pub mod app;
pub mod body;
pub mod fields;
pub mod head;
pub mod http;
pub mod session;

type Slots = pool::Fixed<{ Gzip::SLOTS.get() }, { Gzip::CAPACITY.get() }>;
type Content<'d> = data::Content<'d, Infallible, Slots>;

pub struct Grouped;

impl headers::Fields for Grouped {
    const FIELDS: headers::Group<'static> = literal!(headers::Group::try_new(
        &fields::ENTRIES,
        b"x-first: one\r\nx-second:  two\r\n",
    ));

    type Lines = headers::Line<Self, 1, headers::Line<Self, 0>>;
}

pub const GROUP: PhantomData<Grouped> = PhantomData;
