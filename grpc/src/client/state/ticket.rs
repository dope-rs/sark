use sark_core::life::session;

use crate::{
    Status,
    client::{receive, state::calls},
};

pub(in crate::client) trait Ticket<C>: Copy
where
    C: session::Storage,
{
    fn reserve(ingress: &mut receive::Assembler<C>) -> Result<(Self, calls::Target), Status>;
}

impl<C> Ticket<C> for receive::UnaryKey
where
    C: session::Storage,
{
    fn reserve(ingress: &mut receive::Assembler<C>) -> Result<(Self, calls::Target), Status> {
        let key = ingress.claim_unary()?;
        Ok((key, calls::Target::Unary(key)))
    }
}

impl<C> Ticket<C> for receive::StreamKey
where
    C: session::Storage,
{
    fn reserve(ingress: &mut receive::Assembler<C>) -> Result<(Self, calls::Target), Status> {
        let key = ingress.claim_stream()?;
        Ok((key, calls::Target::Streaming(key)))
    }
}
