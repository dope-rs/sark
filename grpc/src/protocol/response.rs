use std::mem;

use sark_core::{
    http::{
        field::{
            self, Constant as _,
            metadata::{Metadata, block},
        },
        payload::response::status,
    },
    literal,
};

use crate::{
    Reason, Retained, metadata,
    protocol::section::{self, Valid},
};

#[derive(Clone, Copy)]
pub struct Initial<M>(pub M);

impl field::Constant for Initial<()> {
    const ENTRY: field::Entry<'static> = field::Entry::pseudo(
        field::Pseudo::Status,
        literal!(field::Value::try_bytes(b"200")),
    );
}

impl field::Source for Initial<()> {
    const SECTION_SIZE: Option<usize> =
        Some(super::list_size(Self::ENTRY) + super::list_size(super::ContentType::ENTRY));

    fn emit<'field, Out: field::Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        sink.constant::<Self>()?.constant::<super::ContentType>()
    }
}

impl field::Source for Initial<&metadata::Metadata> {
    fn emit<'field, Out: field::Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        self.0.emit(Initial(()).emit(sink)?)
    }
}

#[derive(PartialEq, Eq)]
#[repr(transparent)]
pub struct Head {
    fields: Valid,
}

impl Head {
    pub fn from_fields<S: Metadata + ?Sized>(fields: &S) -> Result<Self, crate::Status> {
        let fields = section::build::<block::Response, _>(fields, block::Kind::Initial)?;
        Ok(Self::from_owner(fields)?.0)
    }

    pub(crate) fn from_owner(
        fields: Retained,
    ) -> Result<(Self, status::Code, bool), crate::Status> {
        let (fields, header) = Valid::admit::<block::Response>(fields, block::Kind::Initial, ())?;
        if header.has_status() {
            return Err(crate::Status::new(
                crate::Code::Internal,
                Reason::EarlyStatus,
            ));
        }
        Ok((Self { fields }, header.http, header.grpc))
    }

    pub fn metadata(&self) -> metadata::View<'_> {
        metadata::View::from(self.fields.owner())
    }

    pub(crate) fn into_inner(self) -> metadata::Decoded {
        metadata::Decoded::from(self.fields)
    }
}

const _: () = assert!(mem::size_of::<Head>() == mem::size_of::<metadata::Decoded>());
