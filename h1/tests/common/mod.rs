use std::marker::PhantomData;

use sark_http::{literal, payload::response::headers};

pub mod app;
pub mod body;
pub mod fields;
pub mod head;
pub mod session;

pub struct Grouped;

impl headers::Fields for Grouped {
    const FIELDS: headers::Group<'static> = literal!(headers::Group::try_new(
        &fields::ENTRIES,
        b"x-first: one\r\nx-second:  two\r\n",
    ));

    type Lines = headers::Line<Self, 1, headers::Line<Self, 0>>;
}

pub const GROUP: PhantomData<Grouped> = PhantomData;
