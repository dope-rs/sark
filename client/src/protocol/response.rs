use o3::buffer::storage::Shared;
use o3::buffer::{self, resident};
use sark_http::{
    field,
    h1::{field::Entry, head::response::Coding},
    payload::response::status,
};

/// One retained, syntactically admitted HTTP/1 field section.
#[repr(transparent)]
#[derive(Debug)]
pub struct Fields<S> {
    owner: S,
}

impl<S: AsRef<[u8]>> Fields<S> {
    pub fn as_bytes(&self) -> &[u8] {
        self.owner.as_ref()
    }

    pub fn get(&self, name: impl AsRef<str>) -> Option<&[u8]> {
        find(self.as_bytes(), name.as_ref().as_bytes())
    }
}

pub(crate) fn find<'a>(mut bytes: &'a [u8], name: &[u8]) -> Option<&'a [u8]> {
    while let Some((field, value, rest)) = Entry::split(bytes) {
        if field.eq_ignore_ascii_case(name) {
            return Some(field::Error::trim_ows(value));
        }
        bytes = rest;
    }
    None
}

impl<'d> Fields<Shared<resident::State<'d>>> {
    pub(in crate::protocol) const fn admit(owner: Shared<resident::State<'d>>) -> Self {
        Self { owner }
    }
}

impl buffer::Residency for Fields<Shared<resident::State<'_>>> {
    fn resident(&self) -> usize {
        self.owner.resident()
    }
}

/// A body-free incoming HTTP response head tied to its receive owner.
#[derive(Debug)]
pub struct Head<'d> {
    status: status::Code,
    coding: Coding,
    fields: Fields<Shared<resident::State<'d>>>,
}

impl<'d> Head<'d> {
    pub(crate) const fn new(
        status: status::Code,
        coding: Coding,
        fields: Fields<Shared<resident::State<'d>>>,
    ) -> Self {
        Self {
            status,
            coding,
            fields,
        }
    }

    pub const fn status(&self) -> status::Code {
        self.status
    }

    pub const fn headers(&self) -> &Fields<Shared<resident::State<'d>>> {
        &self.fields
    }

    pub(crate) fn into_parts(self) -> (status::Code, Coding, Fields<Shared<resident::State<'d>>>) {
        (self.status, self.coding, self.fields)
    }
}

/// Retained response body bytes admitted by the client codec.
#[repr(transparent)]
#[derive(Debug)]
pub struct Data<'d> {
    owner: Shared<resident::State<'d>>,
}

impl<'d> Data<'d> {
    pub(crate) const fn from_owner(owner: Shared<resident::State<'d>>) -> Self {
        Self { owner }
    }

    pub fn as_slice(&self) -> &[u8] {
        self.owner.as_ref()
    }

    pub fn len(&self) -> usize {
        self.owner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.owner.is_empty()
    }

    pub(crate) fn into_owner(self) -> Shared<resident::State<'d>> {
        self.owner
    }
}

impl buffer::Residency for Data<'_> {
    fn resident(&self) -> usize {
        self.owner.resident()
    }
}

/// One typed event from an HTTP/1 response.
#[derive(Debug)]
pub enum Event<'d> {
    Informational(Head<'d>),
    Head(Head<'d>),
    Data(Data<'d>),
    Trailers(Fields<Shared<resident::State<'d>>>),
}

const _: () = assert!(
    core::mem::size_of::<Fields<Shared<resident::State<'static>>>>()
        == core::mem::size_of::<Shared<resident::State<'static>>>()
);
const _: () = assert!(
    core::mem::size_of::<Data<'static>>()
        == core::mem::size_of::<Shared<resident::State<'static>>>()
);
