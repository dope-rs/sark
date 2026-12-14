//! One-pass gRPC field-section admission and retained ownership.

use o3::buffer::pool;
use sark_core::http::field::metadata::{
    self, block,
    map::record,
    packed::prefix::Prefix,
    section::{
        rules,
        state::{complete, decode, fixed},
        storage,
    },
};

use crate::{FieldPlan, Reason, Retained};

const GRPC_MEDIA_TYPE: &[u8] = b"application/grpc";

mod current;
mod fields;
pub(crate) mod seal;

pub const PREFIX: usize = 2 * size_of::<[u32; 2]>() + size_of::<u64>() + 1;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Destination {
    #[default]
    Unset,
    Http,
    Grpc {
        first: bool,
    },
}

impl rules::RawSelection for Destination {
    const CONTENT_TYPE: Option<rules::Media<'static, Self>> = Some(rules::Media {
        base: GRPC_MEDIA_TYPE,
        other: Self::Http,
        first: Self::Grpc { first: true },
        later: Self::Grpc { first: false },
    });
}
pub(crate) use fields::{Failure, Terminal, Trailers, Valid};

pub(crate) fn build<C: block::Initial, S: metadata::Metadata + ?Sized>(
    fields: &S,
    kind: block::Kind,
) -> Result<Retained, crate::Status> {
    let fields = fields.fields();
    let capacity = fields.clone().try_fold(PREFIX, |capacity, field| {
        add_capacity(capacity, field.name, field.value.len())
    })?;
    let lease = pool::Span::try_new(capacity)?;
    let mut writer = storage::Writer::<Retained>::try_new(lease)?;
    let mut section = <fixed::Raw<C> as complete::Sink<FieldPlan, C>>::new(
        kind,
        block::Connect::Disabled,
        block::Version::Two,
    );
    let mut scratch = storage::Scratch::default();
    for field in fields {
        let name = record::Span::from_slice(field.name);
        let value = block::Valued::from(record::Span::from_slice(field.value));
        rules::Validate::value(&mut section, value.validation());
        let next = <fixed::Raw<C> as complete::Sink<FieldPlan, C>>::select(
            &mut section,
            block::Named::from(name),
        );
        if let decode::Indexed::Buffered(rule) = next {
            <fixed::Raw<C> as complete::Sink<FieldPlan, C>>::push::<rules::RejectPush>(
                &mut section,
                &mut writer,
                &mut scratch,
                rule,
                name,
                value,
                field.indexing,
            )?;
        }
    }
    match <fixed::Raw<C> as complete::Sink<FieldPlan, C>>::finish(section, writer, &mut scratch) {
        Ok(decode::Final::Initial(head, _)) => Ok(head.into_parts().0),
        Ok(decode::Final::Other(head, _)) => Ok(head.into_parts().0),
        Ok(decode::Final::Rejected(_)) => Err(crate::Status::new(
            crate::Code::InvalidArgument,
            Reason::FieldSection,
        )),
        Err(error) => match error {},
    }
}

fn add_capacity(capacity: usize, name: &[u8], vlen: usize) -> Result<usize, crate::Status> {
    if name.len() > u32::MAX as usize {
        return Err(crate::Status::length(Reason::HeaderBounds, name.len()));
    }
    if vlen > u32::MAX as usize {
        return Err(crate::Status::length(Reason::HeaderBounds, vlen));
    }
    capacity
        .checked_add(Prefix::LEN + name.len() + vlen)
        .ok_or_else(|| crate::Status::new(crate::Code::Internal, Reason::HeaderCapacity))
}
