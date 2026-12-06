use std::mem;

use sark_http::{
    field::metadata::{Metadata, block},
    field::{self, Constant as _},
    literal,
};

use crate::{
    Reason, Retained,
    metadata::{self, sealed},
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
        sealed::emit(self.0, Initial(()).emit(sink)?)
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
        Self::from_owner(fields)
    }

    pub(crate) fn from_owner(fields: Retained) -> Result<Self, crate::Status> {
        let fields = Valid::admit::<block::Response>(fields, block::Kind::Initial)?;
        if fields.header().has_status() {
            return Err(crate::Status::new(
                crate::Code::Internal,
                Reason::EarlyStatus,
            ));
        }
        Ok(Self { fields })
    }

    pub(crate) fn is_grpc(&self) -> bool {
        self.fields.header().grpc
    }

    pub(in crate::protocol) fn owner(&self) -> &Valid {
        &self.fields
    }

    pub fn metadata(&self) -> metadata::View<'_> {
        metadata::View::from(&self.fields)
    }

    pub(crate) fn into_inner(self) -> metadata::Decoded {
        metadata::Decoded::from(self.fields)
    }
}

const _: () = assert!(mem::size_of::<Head>() == mem::size_of::<metadata::Decoded>());
