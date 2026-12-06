//! One-pass gRPC field-section admission and retained ownership.

use o3::buffer::pool;
use sark_http::field::metadata::{
    self, block,
    map::record,
    packed::{self, prefix::Prefix},
    section::{
        rules,
        state::{complete, decode, fixed},
        storage,
    },
};

use crate::Reason;

use seal::Seal;

const JOINED: u32 = 1 << 31;
const GRPC_MEDIA_TYPE: &[u8] = b"application/grpc";

mod part;
pub(crate) mod seal;
mod sealed;

pub type Owner = packed::Decoded<pool::Span, { seal::LEN }>;
pub type Plan<S = ()> = rules::RetainRaw<{ seal::LEN }, S>;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Destination {
    #[default]
    Http,
    Grpc,
}

impl rules::RawSelection for Destination {
    const CONTENT_TYPE: Option<(Self, &'static [u8])> = Some((Self::Grpc, GRPC_MEDIA_TYPE));
}
pub(crate) use sealed::{Failure, Terminal, Trailers, Valid};

pub(crate) fn build<C: block::Initial, S: metadata::Metadata + ?Sized>(
    fields: &S,
    kind: block::Kind,
) -> Result<Owner, crate::Status> {
    let fields = fields.fields();
    let capacity = fields.clone().try_fold(seal::LEN, |capacity, field| {
        add_capacity(capacity, field.name, field.value.len())
    })?;
    let lease = pool::Span::try_new(capacity)?;
    let mut writer = storage::Writer::<Owner>::try_new(lease)?;
    let mut section = fixed::Raw::<C>::h2(kind, block::Connect::Disabled);
    let mut scratch = storage::Scratch::default();
    for field in fields {
        let name = record::Span::from_slice(field.name);
        let value = block::Valued::from_span(record::Span::from_slice(field.value));
        rules::Validate::value(&mut section, value.validation());
        let next = <fixed::Raw<C> as complete::Sink<Plan, C>>::select(
            &mut section,
            block::Named::from_span(name),
        );
        if let decode::Indexed::Buffered(rule) = next {
            <fixed::Raw<C> as complete::Sink<Plan, C>>::push::<rules::RejectPush>(
                &mut section,
                &mut writer,
                &mut scratch,
                rule,
                name,
                value.span(),
                field.indexing,
            )?;
        }
    }
    match <fixed::Raw<C> as complete::Sink<Plan, C>>::finish(section, writer, &mut scratch) {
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
